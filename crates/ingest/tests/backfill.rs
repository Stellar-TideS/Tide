//! Data lake reads, live ingestion falling back to the lake, and backfill jobs, against
//! a fake RPC, a local data lake directory and a real Postgres.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use stellar_xdr::{
    ContractEvent, ContractExecutable, Hash, Int128Parts, LedgerCloseMeta, Limits, ReadXdr, ScVal,
};
use tide_core::{ContractAddress, Network};
use tide_ingest::backfill::{BackfillConfig, Backfiller, NetworkSource};
use tide_ingest::datalake::{DataLake, LakeError};
use tide_ingest::fixtures::{
    ChainBuilder, FixtureTx, code_data, code_key, code_upload, contract_event, instance_create,
    instance_data, instance_key, instance_upgrade, ledger_info, write_lake,
};
use tide_ingest::rpc::RpcClient;
use tide_ingest::{IngestError, Ingester, IngesterConfig, Step};
use tide_store::testing::TestDb;
use tide_store::{EncryptedSecret, JobStatus, NewBackfill, NewSubscription, Store};

mod common;
use common::{FakeRpc, fake_server};

const V1: &[u8] = include_bytes!("../../decode/tests/data/events_v1.wasm");
const V2: &[u8] = include_bytes!("../../decode/tests/data/events_v2.wasm");
const SAC: [u8; 32] = [7; 32];
const NET: Network = Network::Testnet;

fn temp_dir(name: &str) -> PathBuf {
    let n: u64 = rand::random();
    let d = std::env::temp_dir().join(format!("tide-{name}-{n:x}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn file_url(p: &std::path::Path) -> String {
    format!("file://{}", p.display())
}

fn transfer(contract: [u8; 32], n: u64) -> ContractEvent {
    contract_event(
        contract,
        "transfer",
        ScVal::I128(Int128Parts { hi: 0, lo: n }),
    )
}

/// Consecutive ledgers from 100 with one watched transfer each.
fn busy_chain(n: u32) -> Vec<LedgerCloseMeta> {
    let mut chain = ChainBuilder::new(100, [0; 32]);
    (0..n)
        .map(|i| {
            chain.ledger(vec![FixtureTx {
                hash: [i as u8 + 1; 32],
                op_events: vec![vec![transfer(SAC, u64::from(100 + i))]],
                ..Default::default()
            }])
        })
        .collect()
}

fn shared(db: &TestDb) -> Arc<Store> {
    Arc::new(Store::from_pool(db.store.pool().clone()))
}

async fn ledgers_with_events(db: &TestDb) -> Vec<u32> {
    let mut l: Vec<u32> = db
        .store
        .recent_events(NET, None, 1000)
        .await
        .unwrap()
        .iter()
        .map(|e| e.ledger)
        .collect();
    l.sort_unstable();
    l
}

#[tokio::test]
async fn reads_a_local_lake_and_checks_its_network() {
    let dir = temp_dir("lake");
    let chain = busy_chain(10);
    // Batches of 3 in partitions of 2 batches: keys span several folders.
    write_lake(&dir, NET.passphrase(), &chain, 3, 2);
    let lake = DataLake::open(&file_url(&dir), NET).await.unwrap();
    let got = lake.get_ledgers(101, 5).await.unwrap();
    let seqs: Vec<u32> = got
        .iter()
        .map(|l| match l {
            LedgerCloseMeta::V2(m) => m.ledger_header.header.ledger_seq,
            _ => 0,
        })
        .collect();
    assert_eq!(seqs, vec![101, 102, 103, 104, 105]);
    // Stops at the end of what the lake has.
    assert_eq!(lake.get_ledgers(108, 10).await.unwrap().len(), 2);
    assert!(lake.get_ledgers(200, 3).await.unwrap().is_empty());

    let err = DataLake::open(&file_url(&dir), Network::Mainnet)
        .await
        .unwrap_err();
    assert!(matches!(err, LakeError::WrongNetwork { .. }));

    // Without a manifest at the root, the newest dated folder is used (as public testnet).
    let root = temp_dir("dated");
    write_lake(
        &root.join("2025-01-01"),
        Network::Mainnet.passphrase(),
        &chain[..2],
        1,
        64000,
    );
    write_lake(&root.join("2025-06-18"), NET.passphrase(), &chain, 1, 64000);
    let lake = DataLake::open(&file_url(&root), NET).await.unwrap();
    assert!(lake.url().contains("2025-06-18"));
    assert_eq!(lake.get_ledgers(100, 3).await.unwrap().len(), 3);
}

/// Live ingestion behind RPC retention reads from the lake, then switches back to RPC.
#[tokio::test]
async fn live_ingestion_fills_a_retention_gap_from_the_lake() {
    let db = TestDb::start().await.unwrap();
    db.store
        .add_contract(NET, &ContractAddress::from_bytes(SAC))
        .await
        .unwrap();
    let chain = busy_chain(16); // 100..=115
    let fake = FakeRpc::new();
    fake.put_entry(
        &instance_key(SAC),
        &instance_data(SAC, ContractExecutable::StellarAsset),
        10,
    );
    for l in &chain {
        fake.push(ledger_info(l));
    }
    fake.0.lock().unwrap().oldest = 110;
    let dir = temp_dir("gap");
    write_lake(&dir, NET.passphrase(), &chain[..13], 1, 64000); // 100..=112
    let server = fake_server(&fake).await;

    let cfg = IngesterConfig {
        batch_size: 2,
        start_ledger: Some(100),
        lake_batch_size: 4,
        retention_margin: 0,
        ..IngesterConfig::new(NET)
    };
    let rpc = Arc::new(RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap());
    let lake = Arc::new(DataLake::open(&file_url(&dir), NET).await.unwrap());
    let mut ing = Ingester::new(cfg.clone(), rpc.clone(), shared(&db)).with_lake(lake);
    while ing.step().await.unwrap() != Step::CaughtUp {}

    assert_eq!(
        ledgers_with_events(&db).await,
        (100..=115).collect::<Vec<_>>()
    );
    // Lake pages up to the retention edge (known from getHealth), then RPC.
    assert_eq!(fake.take_requests(), vec![112, 114]);
    let c = db.store.cursor(NET).await.unwrap().unwrap();
    assert_eq!(c.ledger, 115);

    // A gap the lake cannot fill is an error, and the cursor stays put.
    let db2 = TestDb::start().await.unwrap();
    let dir2 = temp_dir("short");
    write_lake(&dir2, NET.passphrase(), &chain[..5], 1, 64000); // 100..=104
    let lake2 = Arc::new(DataLake::open(&file_url(&dir2), NET).await.unwrap());
    let mut ing = Ingester::new(cfg, rpc, shared(&db2)).with_lake(lake2);
    let mut last = None;
    for _ in 0..5 {
        match ing.step().await {
            Ok(_) => {}
            Err(e) => {
                last = Some(e);
                break;
            }
        }
    }
    assert!(matches!(last, Some(IngestError::NotInLake { ledger: 105 })));
    assert_eq!(db2.store.cursor(NET).await.unwrap().unwrap().ledger, 104);
}

struct Fx {
    contract: ContractAddress,
    v1_hash: [u8; 32],
    v2_hash: [u8; 32],
    v1_events: Vec<ContractEvent>,
    v2_events: Vec<ContractEvent>,
}

fn fx() -> Fx {
    let j: Value =
        serde_json::from_str(include_str!("../../decode/tests/data/events.json")).unwrap();
    let hash = |k: &str| -> [u8; 32] {
        hex::decode(j[k].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap()
    };
    let events = |k: &str| -> Vec<ContractEvent> {
        j[k].as_array()
            .unwrap()
            .iter()
            .map(|e| ContractEvent::from_xdr_base64(e.as_str().unwrap(), Limits::none()).unwrap())
            .collect()
    };
    Fx {
        contract: j["contract_id"].as_str().unwrap().parse().unwrap(),
        v1_hash: hash("v1_wasm_hash"),
        v2_hash: hash("v2_wasm_hash"),
        v1_events: events("v1_events"),
        v2_events: events("v2_events"),
    }
}

/// A contract deployed at 101 with v1, upgraded to v2 mid-transaction at 110; live
/// ingestion starts at 125. The backfill job decodes everything before 125 with the
/// code that emitted it, though nothing recorded v1 before.
#[tokio::test]
async fn backfill_decodes_history_across_an_unseen_upgrade() {
    let f = fx();
    let c = *f.contract.bytes();
    let db = TestDb::start().await.unwrap();
    db.store.add_contract(NET, &f.contract).await.unwrap();

    let wasm = |h: [u8; 32]| ContractExecutable::Wasm(Hash(h));
    let mut chain = ChainBuilder::new(100, [0; 32]);
    let mut ledgers = Vec::new();
    for seq in 100..=127u32 {
        let tx = match seq {
            101 => FixtureTx {
                hash: [1; 32],
                op_changes: vec![vec![instance_create(c, wasm(f.v1_hash))]],
                ..Default::default()
            },
            105 => FixtureTx {
                hash: [2; 32],
                op_events: vec![f.v1_events.clone()],
                ..Default::default()
            },
            110 => {
                let mut changes = vec![code_upload(f.v2_hash, V2)];
                changes.extend(instance_upgrade(c, wasm(f.v1_hash), wasm(f.v2_hash)));
                FixtureTx {
                    hash: [3; 32],
                    op_events: vec![vec![f.v1_events[0].clone()], vec![], f.v2_events.clone()],
                    op_changes: vec![vec![], changes],
                    ..Default::default()
                }
            }
            115 | 125 => FixtureTx {
                hash: [seq as u8; 32],
                op_events: vec![f.v2_events.clone()],
                ..Default::default()
            },
            _ => FixtureTx::default(),
        };
        ledgers.push(chain.ledger(vec![tx]));
    }

    // RPC: current state (v2 since 110), v1 code still retrievable, v2 code not.
    let fake = FakeRpc::new();
    fake.put_entry(&instance_key(c), &instance_data(c, wasm(f.v2_hash)), 110);
    fake.put_entry(&code_key(f.v1_hash), &code_data(f.v1_hash, V1), 90);
    for l in &ledgers {
        fake.push(ledger_info(l));
    }
    fake.0.lock().unwrap().oldest = 120;
    let server = fake_server(&fake).await;
    let rpc = Arc::new(RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap());
    let store = shared(&db);

    // A webhook on the contract; the job opts in to delivering backfilled events.
    let sub = db
        .store
        .create_subscription(&NewSubscription {
            tenant_id: tide_store::DEFAULT_TENANT,
            network: NET,
            contract: f.contract.clone(),
            url: "http://example.invalid/hook".into(),
            topic_filters: vec![],
            field_filters: vec![],
            secret: EncryptedSecret {
                ciphertext: vec![0; 48],
                nonce: vec![0; 12],
            },
        })
        .await
        .unwrap();

    // Live ingestion from 125.
    let cfg = IngesterConfig {
        start_ledger: Some(125),
        ..IngesterConfig::new(NET)
    };
    let mut ing = Ingester::new(cfg, rpc.clone(), store.clone());
    while ing.step().await.unwrap() != Step::CaughtUp {}
    assert_eq!(
        db.store.live_from(NET, &f.contract).await.unwrap(),
        Some(125)
    );
    let live_queued = db
        .store
        .pending_deliveries(sub.id, 1000)
        .await
        .unwrap()
        .len();
    assert_eq!(live_queued, f.v2_events.len());

    let job = db
        .store
        .create_backfill(&NewBackfill {
            tenant_id: tide_store::DEFAULT_TENANT,
            network: NET,
            contract: f.contract.clone(),
            from_ledger: 100,
            to_ledger: None,
            deliver_webhooks: true,
        })
        .await
        .unwrap();

    let dir = temp_dir("history");
    write_lake(&dir, NET.passphrase(), &ledgers, 2, 8);
    let lake = Arc::new(DataLake::open(&file_url(&dir), NET).await.unwrap());
    let runner = Backfiller::new(
        BackfillConfig {
            batch_size: 4,
            ..BackfillConfig::new("test")
        },
        store.clone(),
        HashMap::from([(
            NET,
            NetworkSource {
                rpc,
                lake: Some(lake),
            },
        )]),
    );
    assert_eq!(runner.run_pending().await.unwrap(), 1);

    let j = db.store.backfill(job.id).await.unwrap().unwrap();
    assert_eq!(j.status, JobStatus::Done, "{:?}", j.error);
    assert_eq!(j.to_ledger, Some(124));
    assert_eq!(j.ledgers_done, 25);
    let backfilled = f.v1_events.len() + 1 + 2 * f.v2_events.len();
    assert_eq!(j.events_stored, backfilled as u64);
    // Metered to the job's tenant as backfilled usage.
    let month = tide_store::period_of(chrono::Utc::now());
    let usage = db.store.usage(j.tenant_id, month, month).await.unwrap();
    assert!(
        usage.contains(&(month, "events_backfilled".into(), backfilled as u64)),
        "{usage:?}"
    );

    let mut events = db.store.recent_events(NET, None, 100).await.unwrap();
    events.reverse();
    let got: Vec<_> = events
        .iter()
        .map(|e| (e.ledger, e.spec_event.clone(), e.wasm_hash.clone()))
        .collect();
    let v1 = Some(hex::encode(f.v1_hash));
    let v2 = Some(hex::encode(f.v2_hash));
    let s = |n: &str| Some(n.to_owned());
    assert_eq!(
        got,
        vec![
            (105, s("Transfer"), v1.clone()),
            (105, s("Transfer"), v1.clone()),
            (105, s("ConfigSet"), v1.clone()),
            (105, s("Pair"), v1.clone()),
            (105, None, v1.clone()),
            (105, None, v1.clone()),
            // Same transaction: before the upgrade with v1, after it with v2.
            (110, s("Transfer"), v1.clone()),
            (110, s("TransferV2"), v2.clone()),
            // Decoded before v2's upload was read (pages run newest first), then
            // re-decoded when the job finished.
            (115, s("TransferV2"), v2.clone()),
            // Live, outside the job: v2's code was not available when it was ingested.
            (125, None, v2.clone()),
        ]
    );

    // History gained what the ledgers showed; the current executable is untouched.
    let history = db.store.executable_history(NET, &f.contract).await.unwrap();
    let rows: Vec<_> = history
        .iter()
        .map(|(l, e, src)| (*l, e.wasm_hash(), src.as_str()))
        .collect();
    // The upgrade at 110 was already known from RPC; the deployment at 101 is new.
    assert_eq!(
        rows,
        vec![
            (110, Some(f.v2_hash), "rpc"),
            (101, Some(f.v1_hash), "backfill")
        ]
    );
    let current = db.store.contract(NET, &f.contract).await.unwrap().unwrap();
    assert_eq!(current.executable.unwrap().wasm_hash(), Some(f.v2_hash));

    // Opted in: every backfilled event is queued, in order, after the live ones.
    let pending = db.store.pending_deliveries(sub.id, 1000).await.unwrap();
    assert_eq!(pending.len(), live_queued + backfilled);
    let positions: Vec<_> = pending.iter().map(|p| p.position).collect();
    let mut sorted = positions.clone();
    sorted.sort();
    assert_eq!(positions, sorted);

    // A second job over the same range stores nothing new and queues nothing.
    let again = db
        .store
        .create_backfill(&NewBackfill {
            tenant_id: tide_store::DEFAULT_TENANT,
            network: NET,
            contract: f.contract.clone(),
            from_ledger: 100,
            to_ledger: Some(124),
            deliver_webhooks: false,
        })
        .await
        .unwrap();
    runner.run_pending().await.unwrap();
    let j = db.store.backfill(again.id).await.unwrap().unwrap();
    assert_eq!((j.status, j.events_stored), (JobStatus::Done, 0));
    assert_eq!(
        db.store
            .pending_deliveries(sub.id, 1000)
            .await
            .unwrap()
            .len(),
        live_queued + backfilled
    );
}

/// Without a data lake, jobs inside RPC retention read from RPC; others fail with a reason.
#[tokio::test]
async fn backfill_uses_rpc_inside_retention_and_fails_outside_it() {
    let db = TestDb::start().await.unwrap();
    let sac = ContractAddress::from_bytes(SAC);
    db.store.add_contract(NET, &sac).await.unwrap();
    let fake = FakeRpc::new();
    fake.put_entry(
        &instance_key(SAC),
        &instance_data(SAC, ContractExecutable::StellarAsset),
        10,
    );
    for l in busy_chain(12) {
        fake.push(ledger_info(&l)); // 100..=111
    }
    fake.0.lock().unwrap().oldest = 102;
    let server = fake_server(&fake).await;
    let rpc = Arc::new(RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap());
    let store = shared(&db);
    let cfg = IngesterConfig {
        start_ledger: Some(108),
        ..IngesterConfig::new(NET)
    };
    let mut ing = Ingester::new(cfg, rpc.clone(), store.clone());
    while ing.step().await.unwrap() != Step::CaughtUp {}

    let ok = db
        .store
        .create_backfill(&NewBackfill {
            tenant_id: tide_store::DEFAULT_TENANT,
            network: NET,
            contract: sac.clone(),
            from_ledger: 103,
            to_ledger: None,
            deliver_webhooks: false,
        })
        .await
        .unwrap();
    let runner = Backfiller::new(
        BackfillConfig {
            batch_size: 2,
            max_failures: 1,
            ..BackfillConfig::new("test")
        },
        store,
        HashMap::from([(NET, NetworkSource { rpc, lake: None })]),
    );
    runner.run_pending().await.unwrap();
    let j = db.store.backfill(ok.id).await.unwrap().unwrap();
    assert_eq!((j.status, j.to_ledger), (JobStatus::Done, Some(107)));
    assert_eq!(
        ledgers_with_events(&db).await,
        (103..=111).collect::<Vec<_>>()
    );

    let bad = db
        .store
        .create_backfill(&NewBackfill {
            tenant_id: tide_store::DEFAULT_TENANT,
            network: NET,
            contract: sac,
            from_ledger: 100,
            to_ledger: Some(101),
            deliver_webhooks: false,
        })
        .await
        .unwrap();
    runner.run_pending().await.unwrap();
    let j = db.store.backfill(bad.id).await.unwrap().unwrap();
    assert_eq!(j.status, JobStatus::Failed);
    assert!(
        j.error
            .unwrap()
            .contains("neither in the data lake nor in RPC retention")
    );
}
