//! Spec decoding and upgrade tracking end to end: fake RPC, real Postgres, real SDK
//! contracts (testdata/contracts) upgraded from v1 to v2 mid-stream.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use stellar_xdr::{ContractEvent, ContractExecutable, Hash, Limits, ReadXdr, ScString, ScVal};
use tide_core::{ContractAddress, Executable, Network};
use tide_ingest::fixtures::{
    ChainBuilder, FixtureTx, code_data, code_key, code_upload, contract_event, instance_data,
    instance_key, instance_write, ledger_info,
};
use tide_ingest::rpc::RpcClient;
use tide_ingest::{Ingester, IngesterConfig, Step};
use tide_store::testing::TestDb;

mod common;
use common::{FakeRpc, fake_server};

const V1: &[u8] = include_bytes!("../../decode/tests/data/events_v1.wasm");
const V2: &[u8] = include_bytes!("../../decode/tests/data/events_v2.wasm");
const SAC: [u8; 32] = [0x5a; 32];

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

#[tokio::test]
async fn decodes_with_spec_and_follows_an_upgrade() {
    let f = fx();
    let db = TestDb::start().await.unwrap();
    let net = Network::Testnet;
    let sac = ContractAddress::from_bytes(SAC);
    db.store.add_contract(net, &f.contract).await.unwrap();
    db.store.add_contract(net, &sac).await.unwrap();

    // Current RPC state: contract runs v1 (code on RPC); SAC has no wasm.
    // v2's code is NOT on RPC: Tide must take it from the ledger that uploads it.
    let fake = FakeRpc::new();
    let c = *f.contract.bytes();
    fake.put_entry(
        &instance_key(c),
        &instance_data(c, ContractExecutable::Wasm(Hash(f.v1_hash))),
        90,
    );
    fake.put_entry(&code_key(f.v1_hash), &code_data(f.v1_hash, V1), 80);
    fake.put_entry(
        &instance_key(SAC),
        &instance_data(SAC, ContractExecutable::StellarAsset),
        10,
    );

    let mut chain = ChainBuilder::new(100, [0; 32]);
    let asset = ScVal::String(ScString("native".try_into().unwrap()));
    let sac_transfer = {
        let mut e = contract_event(
            SAC,
            "transfer",
            ScVal::I128(stellar_xdr::Int128Parts { hi: 0, lo: 9 }),
        );
        let stellar_xdr::ContractEventBody::V0(b) = &mut e.body;
        let from = f.v1_events[0].clone();
        let stellar_xdr::ContractEventBody::V0(fb) = &from.body;
        let mut topics = b.topics.to_vec();
        topics.extend([fb.topics[1].clone(), fb.topics[2].clone(), asset]);
        b.topics = topics.try_into().unwrap();
        e
    };
    fake.push(ledger_info(&chain.ledger(vec![FixtureTx {
        hash: [1; 32],
        op_events: vec![f.v1_events.clone(), vec![sac_transfer]],
        ..Default::default()
    }])));
    fake.push(ledger_info(&chain.ledger(vec![FixtureTx {
        hash: [2; 32],
        op_events: vec![vec![], f.v2_events.clone()],
        op_changes: vec![vec![
            code_upload(f.v2_hash, V2),
            instance_write(c, ContractExecutable::Wasm(Hash(f.v2_hash))),
        ]],
        ..Default::default()
    }])));

    let server = fake_server(&fake).await;
    let rpc = RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap();
    let store = Arc::new(tide_store::Store::from_pool(db.store.pool().clone()));
    let cfg = IngesterConfig {
        start_ledger: Some(100),
        ..IngesterConfig::new(net)
    };
    let mut ing = Ingester::new(cfg, Arc::new(rpc), store);
    while ing.step().await.unwrap() != Step::CaughtUp {}

    let mut events = db.store.recent_events(net, None, 50).await.unwrap();
    events.reverse();
    let got: Vec<_> = events
        .iter()
        .map(|e| {
            (
                e.ledger,
                e.decode_mode.as_str(),
                e.spec_event.as_deref(),
                e.wasm_hash.clone(),
            )
        })
        .collect();
    let v1 = Some(hex::encode(f.v1_hash));
    let v2 = Some(hex::encode(f.v2_hash));
    assert_eq!(
        got,
        vec![
            (100, "spec", Some("Transfer"), v1.clone()),
            (100, "spec", Some("Transfer"), v1.clone()),
            (100, "spec", Some("ConfigSet"), v1.clone()),
            (100, "spec", Some("Pair"), v1.clone()),
            (100, "token", None, v1.clone()),
            (100, "generic", None, v1.clone()),
            (100, "token", None, None),
            (101, "spec", Some("TransferV2"), v2.clone()),
        ]
    );
    assert_eq!(
        events[2].fields.as_ref().unwrap()["settings"]["tier"],
        json!("Gold")
    );
    assert_eq!(events[6].fields.as_ref().unwrap()["asset"], json!("native"));
    assert_eq!(events[7].fields.as_ref().unwrap()["fee"], json!(25));

    // Current executable and history.
    let w = db.store.contract(net, &f.contract).await.unwrap().unwrap();
    assert_eq!(w.executable, Some(Executable::Wasm { hash: f.v2_hash }));
    assert_eq!(w.executable_ledger, Some(101));
    let history = db.store.executable_history(net, &f.contract).await.unwrap();
    assert_eq!(
        history,
        vec![
            (90, Executable::Wasm { hash: f.v1_hash }, "rpc".to_owned()),
            (
                101,
                Executable::Wasm { hash: f.v2_hash },
                "ledger".to_owned()
            ),
        ]
    );
    let sac_exec = db
        .store
        .contract(net, &sac)
        .await
        .unwrap()
        .unwrap()
        .executable;
    assert_eq!(sac_exec, Some(Executable::StellarAsset));

    // Both specs are stored by hash.
    assert!(db.store.wasm_spec(&f.v1_hash).await.unwrap().is_some());
    assert!(db.store.wasm_spec(&f.v2_hash).await.unwrap().is_some());
}

#[tokio::test]
async fn unknown_contract_is_missing_and_decodes_generically() {
    let db = TestDb::start().await.unwrap();
    let net = Network::Testnet;
    let ghost = ContractAddress::from_bytes([0x66; 32]);
    db.store.add_contract(net, &ghost).await.unwrap();
    let fake = FakeRpc::new();
    let mut chain = ChainBuilder::new(100, [0; 32]);
    fake.push(ledger_info(&chain.ledger(vec![FixtureTx {
        hash: [1; 32],
        op_events: vec![vec![contract_event([0x66; 32], "hello", ScVal::U32(1))]],
        ..Default::default()
    }])));
    let server = fake_server(&fake).await;
    let rpc = RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap();
    let store = Arc::new(tide_store::Store::from_pool(db.store.pool().clone()));
    let cfg = IngesterConfig {
        start_ledger: Some(100),
        ..IngesterConfig::new(net)
    };
    let mut ing = Ingester::new(cfg, Arc::new(rpc), store);
    while ing.step().await.unwrap() != Step::CaughtUp {}

    let w = db.store.contract(net, &ghost).await.unwrap().unwrap();
    assert_eq!(w.executable, Some(Executable::Missing));
    let events = db.store.recent_events(net, None, 10).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].decode_mode, "generic");
    assert_eq!(events[0].wasm_hash, None);
}
