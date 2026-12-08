//! End-to-end ingestion against a fake RPC and a real Postgres.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use stellar_xdr::{Int128Parts, ScVal};
use tide_core::{ContractAddress, Network};
use tide_ingest::fixtures::{ChainBuilder, FixtureTx, contract_event, ledger_info};
use tide_ingest::ledger::LedgerError;
use tide_ingest::rpc::{LedgerInfo, RpcClient};
use tide_ingest::{IngestError, Ingester, IngesterConfig, Step};
use tide_store::testing::TestDb;
use tokio_util::sync::CancellationToken;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const WATCHED: [u8; 32] = [7; 32];
const OTHER: [u8; 32] = [8; 32];

struct FakeState {
    passphrase: String,
    oldest: u32,
    ledgers: Vec<LedgerInfo>,
    /// `startLedger` of every getLedgers call.
    requests: Vec<u32>,
}

#[derive(Clone)]
struct FakeRpc(Arc<Mutex<FakeState>>);

impl FakeRpc {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(FakeState {
            passphrase: Network::Testnet.passphrase().into(),
            oldest: 1,
            ledgers: Vec::new(),
            requests: Vec::new(),
        })))
    }

    fn push(&self, info: LedgerInfo) {
        self.0.lock().unwrap().ledgers.push(info);
    }

    fn take_requests(&self) -> Vec<u32> {
        std::mem::take(&mut self.0.lock().unwrap().requests)
    }
}

impl Respond for FakeRpc {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let id = body["id"].clone();
        let mut st = self.0.lock().unwrap();
        let latest = st.ledgers.last().map(|l| l.sequence).unwrap_or(0);
        let reply = match body["method"].as_str().unwrap() {
            "getNetwork" => Ok(json!({ "passphrase": st.passphrase, "protocolVersion": 23 })),
            "getHealth" => Ok(json!({
                "status": "healthy", "latestLedger": latest, "oldestLedger": st.oldest,
                "latestLedgerCloseTime": "0", "oldestLedgerCloseTime": "0",
                "ledgerRetentionWindow": 120960
            })),
            "getLedgers" => {
                let start = body["params"]["startLedger"].as_u64().unwrap() as u32;
                let limit = body["params"]["pagination"]["limit"].as_u64().unwrap() as usize;
                st.requests.push(start);
                if start < st.oldest || start > latest {
                    Err(format!(
                        "start ledger ({start}) must be between the oldest ledger: {} and the latest ledger: {latest}",
                        st.oldest
                    ))
                } else {
                    let ledgers: Vec<&LedgerInfo> = st
                        .ledgers
                        .iter()
                        .filter(|l| l.sequence >= start)
                        .take(limit)
                        .collect();
                    Ok(json!({
                        "ledgers": ledgers, "latestLedger": latest, "oldestLedger": st.oldest,
                        "latestLedgerCloseTime": 0, "oldestLedgerCloseTime": 0, "cursor": "0"
                    }))
                }
            }
            other => Err(format!("unexpected method {other}")),
        };
        let envelope = match reply {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(message) => json!({
                "jsonrpc": "2.0", "id": id, "error": { "code": -32600, "message": message }
            }),
        };
        ResponseTemplate::new(200).set_body_json(envelope)
    }
}

async fn fake_server(fake: &FakeRpc) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(fake.clone())
        .mount(&server)
        .await;
    server
}

fn amount(n: u64) -> ScVal {
    ScVal::I128(Int128Parts { hi: 0, lo: n })
}

/// A ledger with one watched transfer and one unwatched event.
fn busy_ledger(chain: &mut ChainBuilder) -> LedgerInfo {
    let seq = chain.next_seq();
    ledger_info(&chain.ledger(vec![FixtureTx {
        hash: [seq as u8; 32],
        op_events: vec![vec![
            contract_event(OTHER, "noise", ScVal::Void),
            contract_event(WATCHED, "transfer", amount(u64::from(seq))),
        ]],
        ..Default::default()
    }]))
}

fn config(start: u32) -> IngesterConfig {
    IngesterConfig {
        batch_size: 2,
        poll_interval: Duration::from_millis(20),
        start_ledger: Some(start),
        max_backoff: Duration::from_millis(50),
        ..IngesterConfig::new(Network::Testnet)
    }
}

fn ingester(server: &MockServer, db: &TestDb, start: u32) -> Ingester {
    let rpc = RpcClient::new(server.uri(), Duration::from_secs(5)).unwrap();
    let store = tide_store::Store::from_pool(db.store.pool().clone());
    Ingester::new(config(start), Arc::new(rpc), Arc::new(store))
}

async fn drain(ing: &mut Ingester) -> usize {
    let mut total = 0;
    loop {
        match ing.step().await.unwrap() {
            Step::Progress(n) => total += n,
            Step::CaughtUp => return total,
        }
    }
}

async fn setup() -> (TestDb, FakeRpc, MockServer, ChainBuilder) {
    let db = TestDb::start().await.unwrap();
    db.store
        .add_contract(Network::Testnet, &ContractAddress::from_bytes(WATCHED))
        .await
        .unwrap();
    let fake = FakeRpc::new();
    let server = fake_server(&fake).await;
    (db, fake, server, ChainBuilder::new(100, [0; 32]))
}

#[tokio::test]
async fn ingests_resumes_after_restart_and_never_duplicates() {
    let (db, fake, server, mut chain) = setup().await;
    for _ in 0..5 {
        fake.push(busy_ledger(&mut chain));
    }

    let mut ing = ingester(&server, &db, 100);
    assert_eq!(drain(&mut ing).await, 5);
    assert_eq!(fake.take_requests(), vec![100, 102, 104]);
    let cursor = db.store.cursor(Network::Testnet).await.unwrap().unwrap();
    assert_eq!(cursor.ledger, 104);

    // Restart: a fresh ingester resumes from the stored cursor, not from start_ledger.
    for _ in 0..3 {
        fake.push(busy_ledger(&mut chain));
    }
    let mut restarted = ingester(&server, &db, 100);
    assert_eq!(drain(&mut restarted).await, 3);
    assert_eq!(fake.take_requests(), vec![105, 107]);

    let events = db
        .store
        .recent_events(Network::Testnet, None, 100)
        .await
        .unwrap();
    let ledgers: Vec<u32> = events.iter().map(|e| e.ledger).collect();
    assert_eq!(ledgers, (100..=107).rev().collect::<Vec<_>>());
    // Only the watched contract, at its true position (index 1 after the unwatched event).
    assert!(
        events
            .iter()
            .all(|e| e.event_index == 1 && e.name.as_deref() == Some("transfer"))
    );
    assert_eq!(events[0].data, json!("107"));
}

#[tokio::test]
async fn fork_is_rejected_and_cursor_does_not_move() {
    let (db, fake, server, mut chain) = setup().await;
    for _ in 0..3 {
        fake.push(busy_ledger(&mut chain));
    }
    let mut ing = ingester(&server, &db, 100);
    drain(&mut ing).await;
    let before = db.store.cursor(Network::Testnet).await.unwrap().unwrap();
    assert_eq!(before.ledger, 102);

    // RPC now serves a ledger 103 that does not build on our ledger 102.
    let mut fork = ChainBuilder::new(103, [0xaa; 32]);
    fake.push(busy_ledger(&mut fork));
    let err = ing.step().await.unwrap_err();
    assert!(matches!(
        err,
        IngestError::Ledger(LedgerError::PrevHash {
            sequence: 103,
            prev: 102
        })
    ));
    assert_eq!(
        db.store.cursor(Network::Testnet).await.unwrap(),
        Some(before)
    );
    assert_eq!(
        db.store
            .recent_events(Network::Testnet, None, 10)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn gap_behind_rpc_retention_is_reported_not_skipped() {
    let (db, fake, server, mut chain) = setup().await;
    for _ in 0..3 {
        fake.push(busy_ledger(&mut chain));
    }
    let mut ing = ingester(&server, &db, 100);
    drain(&mut ing).await;

    // RPC pruned everything up to 110 while we were down.
    {
        let mut st = fake.0.lock().unwrap();
        st.oldest = 110;
        st.ledgers.clear();
    }
    let mut later = ChainBuilder::new(110, [0x55; 32]);
    for _ in 0..2 {
        fake.push(busy_ledger(&mut later));
    }
    let mut restarted = ingester(&server, &db, 100);
    let err = restarted.step().await.unwrap_err();
    assert!(matches!(
        err,
        IngestError::BehindRetention {
            next: 103,
            oldest: 110
        }
    ));
    assert_eq!(
        db.store
            .cursor(Network::Testnet)
            .await
            .unwrap()
            .unwrap()
            .ledger,
        102
    );
}

#[tokio::test]
async fn wrong_network_is_fatal() {
    let (db, fake, server, mut chain) = setup().await;
    fake.push(busy_ledger(&mut chain));
    fake.0.lock().unwrap().passphrase = Network::Mainnet.passphrase().into();
    let err = ingester(&server, &db, 100)
        .run(CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, IngestError::WrongNetwork { .. }));
    assert_eq!(db.store.cursor(Network::Testnet).await.unwrap(), None);
}

#[tokio::test]
async fn run_follows_new_ledgers_and_stops_on_cancel() {
    let (db, fake, server, mut chain) = setup().await;
    fake.push(busy_ledger(&mut chain));
    let cancel = CancellationToken::new();
    let task = tokio::spawn(ingester(&server, &db, 100).run(cancel.clone()));

    // Ledgers arriving while the ingester polls are picked up.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(30)).await;
        fake.push(busy_ledger(&mut chain));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let c = db.store.cursor(Network::Testnet).await.unwrap();
        if c.is_some_and(|c| c.ledger == 104) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "ingester did not catch up"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
