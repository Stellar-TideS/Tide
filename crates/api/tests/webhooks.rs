#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tide_api::{ApiConfig, AppState};
use tide_core::{ContractAddress, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{Cursor, NewEvent, Store};
use tide_webhooks::SecretBox;
use tokio_util::sync::CancellationToken;

struct App {
    base: String,
    http: reqwest::Client,
    store: Arc<Store>,
    cancel: CancellationToken,
    _db: TestDb,
}

impl Drop for App {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn start(secrets: Option<SecretBox>, block_private: bool) -> App {
    let db = TestDb::start().await.unwrap();
    let store = Arc::new(Store::from_pool(db.store.pool().clone()));
    let cancel = CancellationToken::new();
    let cfg = ApiConfig {
        secrets,
        block_private,
        ..ApiConfig::default()
    };
    let state = AppState::new(store.clone(), &cfg, cancel.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(tide_api::serve(listener, state));
    App {
        base,
        http: reqwest::Client::new(),
        store,
        cancel,
        _db: db,
    }
}

impl App {
    async fn call(
        &self,
        m: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut r = self.http.request(m, format!("{}{path}", self.base));
        if let Some(b) = body {
            r = r.json(&b);
        }
        let r = r.send().await.unwrap();
        let status = r.status();
        let text = r.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }
}

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn event(ledger: u32, idx: u32, c: &ContractAddress, amount: &str) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: 0,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: Utc
            .timestamp_opt(1_700_000_000 + i64::from(ledger), 0)
            .unwrap(),
        event_type: "contract",
        name: Some("transfer".into()),
        topics: json!(["transfer", "GA", "GB"]),
        data: json!(amount),
        event_xdr: vec![1],
        wasm_hash: None,
        decode_mode: "token",
        fields: Some(json!({ "amount": amount })),
        spec_event: None,
    }
}

#[tokio::test]
async fn webhook_lifecycle() {
    use reqwest::Method as M;
    let key = SecretBox::new([3; 32]);
    let app = start(Some(key.clone()), true).await;
    let c = contract(1).to_string();
    let create = |url: &str, extra: Value| {
        let mut b = json!({"network": "testnet", "contract_id": c, "url": url});
        if let (Some(o), Some(e)) = (b.as_object_mut(), extra.as_object()) {
            o.extend(e.clone());
        }
        b
    };

    // The contract must be registered first.
    let (s, body) = app
        .call(
            M::POST,
            "/v1/webhooks",
            Some(create("https://example.com/h", json!({}))),
        )
        .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("register it first")
    );
    app.store
        .add_contract(Network::Testnet, &contract(1))
        .await
        .unwrap();

    for (url, extra) in [
        ("ftp://example.com", json!({})),
        ("http://169.254.169.254/latest", json!({})),
        (
            "https://example.com",
            json!({"field_filters": [{"path": "amount", "op": "eq", "value": 1}]}),
        ),
        (
            "https://example.com",
            json!({"topic_filters": [["**", "x"]]}),
        ),
    ] {
        let (s, body) = app
            .call(M::POST, "/v1/webhooks", Some(create(url, extra.clone())))
            .await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{url} {extra} {body}");
    }

    let filters =
        json!({"field_filters": [{"path": "fields.amount", "op": "gte", "value": "100"}]});
    let (s, created) = app
        .call(
            M::POST,
            "/v1/webhooks",
            Some(create("https://example.com/h", filters)),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{created}");
    let secret = created["secret"].as_str().unwrap().to_owned();
    assert!(secret.starts_with("whsec_"));
    let id = created["webhook"]["id"].as_i64().unwrap();
    assert_eq!(created["webhook"]["status"], "active");

    // Stored encrypted under the server key.
    let (ct, nonce): (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT secret_ciphertext, secret_nonce FROM webhook_subscriptions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(app.store.pool())
    .await
    .unwrap();
    assert!(!ct.windows(secret.len()).any(|w| w == secret.as_bytes()));
    let dec = key
        .decrypt(&tide_store::EncryptedSecret {
            ciphertext: ct,
            nonce,
        })
        .unwrap();
    assert_eq!(dec, secret);

    // Secrets are never listed.
    let (_, list) = app.call(M::GET, "/v1/webhooks?network=testnet", None).await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert!(list[0].get("secret").is_none());
    let (s, got) = app.call(M::GET, &format!("/v1/webhooks/{id}"), None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(got["field_filters"][0]["op"], "gte");

    // Events committed now are queued when they match the field filter.
    let page = [
        event(10, 0, &contract(1), "99"),
        event(10, 1, &contract(1), "100"),
        event(10, 2, &contract(1), "1000000000000000000000"),
    ];
    let next = Cursor {
        ledger: 10,
        hash: [1; 32],
        close_time: Utc::now(),
    };
    let queued = app
        .store
        .commit_page(Network::Testnet, None, &next, (1, &[]), &page, &[])
        .await
        .unwrap();
    assert_eq!(queued, 2);
    let (_, health) = app.call(M::GET, "/health", None).await;
    assert_eq!(health["webhook_queue"], json!({"pending": 2, "dead": 0}));

    // Disable, which blocks replay, then enable.
    let path = format!("/v1/webhooks/{id}");
    let (_, off) = app
        .call(M::PATCH, &path, Some(json!({"enabled": false})))
        .await;
    assert_eq!(off["webhook"]["status"], "disabled");
    assert_eq!(off["webhook"]["disabled_reason"], "disabled by user");
    assert_eq!(off["secret"], Value::Null);
    let (s, _) = app
        .call(
            M::POST,
            &format!("{path}/replay"),
            Some(json!({"from_ledger": 1, "to_ledger": 20})),
        )
        .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (_, on) = app
        .call(
            M::PATCH,
            &path,
            Some(json!({"enabled": true, "rotate_secret": true})),
        )
        .await;
    assert_eq!(on["webhook"]["status"], "active");
    assert_eq!(on["webhook"]["disabled_reason"], Value::Null);
    let rotated = on["secret"].as_str().unwrap();
    assert!(rotated.starts_with("whsec_") && rotated != secret);

    let (s, r) = app
        .call(
            M::POST,
            &format!("{path}/replay"),
            Some(json!({"from_ledger": 1, "to_ledger": 20})),
        )
        .await;
    assert_eq!((s, r), (StatusCode::OK, json!({"queued": 2})));
    let (s, _) = app
        .call(
            M::POST,
            &format!("{path}/replay"),
            Some(json!({"from_ledger": 9, "to_ledger": 1})),
        )
        .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (_, r) = app
        .call(M::POST, &format!("{path}/dead-letters/replay"), None)
        .await;
    assert_eq!(r, json!({"queued": 0}));
    let (_, d) = app
        .call(M::GET, &format!("{path}/dead-letters?limit=5"), None)
        .await;
    assert_eq!(d, json!({"dead_letters": [], "next_cursor": null}));
    let (_, log) = app.call(M::GET, &format!("{path}/deliveries"), None).await;
    assert_eq!(log, json!([]));
    let (s, _) = app
        .call(M::GET, &format!("{path}/deliveries?limit=0"), None)
        .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    let (s, _) = app.call(M::DELETE, &path, None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, _) = app.call(M::DELETE, &path, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = app.call(M::GET, &format!("{path}/deliveries"), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn webhooks_need_a_server_key() {
    let app = start(None, false).await;
    app.store
        .add_contract(Network::Testnet, &contract(1))
        .await
        .unwrap();
    let (s, body) = app
        .call(
            reqwest::Method::POST,
            "/v1/webhooks",
            Some(
                json!({"network": "testnet", "contract_id": contract(1).to_string(),
                        "url": "http://localhost:3000/hook"}),
            ),
        )
        .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "unavailable");
}
