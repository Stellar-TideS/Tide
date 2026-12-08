//! Fake Stellar RPC shared by integration tests.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, dead_code)] // test code

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use stellar_xdr::{LedgerEntryData, LedgerKey, Limits, WriteXdr};
use tide_core::Network;
use tide_ingest::rpc::LedgerInfo;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

pub struct FakeState {
    pub passphrase: String,
    pub oldest: u32,
    pub ledgers: Vec<LedgerInfo>,
    /// `startLedger` of every getLedgers call.
    pub requests: Vec<u32>,
    /// getLedgerEntries: base64 key → (base64 entry data, last modified ledger).
    pub entries: HashMap<String, (String, u32)>,
}

#[derive(Clone)]
pub struct FakeRpc(pub Arc<Mutex<FakeState>>);

impl FakeRpc {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(FakeState {
            passphrase: Network::Testnet.passphrase().into(),
            oldest: 1,
            ledgers: Vec::new(),
            requests: Vec::new(),
            entries: HashMap::new(),
        })))
    }

    pub fn push(&self, info: LedgerInfo) {
        self.0.lock().unwrap().ledgers.push(info);
    }

    pub fn take_requests(&self) -> Vec<u32> {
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
            "getLedgerEntries" => {
                let entries: Vec<Value> = body["params"]["keys"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|k| {
                        let k = k.as_str().unwrap();
                        st.entries.get(k).map(|(xdr, modified)| {
                            json!({ "key": k, "xdr": xdr, "lastModifiedLedgerSeq": modified })
                        })
                    })
                    .collect();
                Ok(json!({ "entries": entries, "latestLedger": latest }))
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

pub async fn fake_server(fake: &FakeRpc) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(fake.clone())
        .mount(&server)
        .await;
    server
}

impl FakeRpc {
    /// Serves `data` for `key` from getLedgerEntries.
    pub fn put_entry(&self, key: &LedgerKey, data: &LedgerEntryData, modified: u32) {
        let k = key.to_xdr_base64(Limits::none()).unwrap();
        let v = data.to_xdr_base64(Limits::none()).unwrap();
        self.0.lock().unwrap().entries.insert(k, (v, modified));
    }
}
