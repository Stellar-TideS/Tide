#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tide_api::{ApiConfig, AppState};
use tide_core::{ContractAddress, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{Cursor, NewEvent, Plan, Store};
use tide_webhooks::SecretBox;
use tokio_util::sync::CancellationToken;

struct App {
    base: String,
    http: reqwest::Client,
    store: Arc<Store>,
    state: AppState,
    cancel: CancellationToken,
    _db: TestDb,
}

impl Drop for App {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn start(multi_tenant: bool, tokens: &[&str]) -> App {
    let db = TestDb::start().await.unwrap();
    let store = Arc::new(Store::from_pool(db.store.pool().clone()));
    let cancel = CancellationToken::new();
    let cfg = ApiConfig {
        tokens: tokens.iter().map(|t| (*t).to_owned()).collect(),
        secrets: Some(SecretBox::new([3; 32])),
        multi_tenant,
        ..ApiConfig::default()
    };
    let state = AppState::new(store.clone(), &cfg, cancel.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(tide_api::serve(listener, state.clone()));
    App {
        base,
        http: reqwest::Client::new(),
        store,
        state,
        cancel,
        _db: db,
    }
}

impl App {
    async fn call(
        &self,
        key: &str,
        m: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let r = self.send(key, m, path, body).await;
        let status = r.status();
        (
            status,
            serde_json::from_str(&r.text().await.unwrap()).unwrap_or(Value::Null),
        )
    }

    async fn send(
        &self,
        key: &str,
        m: Method,
        path: &str,
        body: Option<Value>,
    ) -> reqwest::Response {
        let mut r = self
            .http
            .request(m, format!("{}{path}", self.base))
            .bearer_auth(key);
        if let Some(b) = body {
            r = r.json(&b);
        }
        r.send().await.unwrap()
    }

    async fn get(&self, key: &str, path: &str) -> (StatusCode, Value) {
        self.call(key, Method::GET, path, None).await
    }

    /// A tenant on `plan`, with a key.
    async fn tenant(&self, name: &str, plan: &str) -> String {
        let t = self.store.create_tenant(name, plan, None).await.unwrap();
        self.store.create_api_key(t.id, "test").await.unwrap().1
    }
}

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn event(ledger: u32, idx: u32, c: &ContractAddress, close: i64) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: 0,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: Utc.timestamp_opt(close, 0).unwrap(),
        event_type: "contract",
        name: Some("transfer".into()),
        topics: json!(["transfer", "GA"]),
        data: json!("1"),
        event_xdr: vec![1],
        wasm_hash: None,
        decode_mode: "generic",
        fields: None,
        spec_event: None,
    }
}

fn register(c: &ContractAddress) -> Value {
    json!({ "network": "testnet", "contract_id": c.as_str() })
}

#[tokio::test]
async fn tenants_are_isolated_and_limited() {
    let app = start(true, &["static-token"]).await;
    let s = &app.store;
    s.upsert_plan(&Plan {
        id: "small".into(),
        max_contracts: Some(1),
        max_webhooks: Some(1),
        retention_days: Some(30),
        ..Plan::default()
    })
    .await
    .unwrap();
    s.upsert_plan(&Plan {
        id: "tiny".into(),
        max_events_per_month: Some(2),
        ..Plan::default()
    })
    .await
    .unwrap();
    let a = app.tenant("a", "small").await;
    let b = app.tenant("b", "unlimited").await;
    let q = app.tenant("q", "tiny").await;
    let (c1, c2) = (contract(1), contract(2));

    // Only tenant keys authenticate; static tokens do not in multi-tenant mode.
    assert_eq!(
        app.get("static-token", "/v1/contracts").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.get("tide_000000000000_nope", "/v1/contracts").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(app.get(&a, "/health").await.0, StatusCode::OK);

    let (st, _) = app
        .call(&a, Method::POST, "/v1/contracts", Some(register(&c1)))
        .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, body) = app
        .call(&a, Method::POST, "/v1/contracts", Some(register(&c2)))
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(body["error"]["code"], "quota_exceeded");
    // Re-registering an existing contract is not a new one.
    let (st, _) = app
        .call(&a, Method::POST, "/v1/contracts", Some(register(&c1)))
        .await;
    assert_eq!(st, StatusCode::OK);
    for key in [&b, &q] {
        let (st, _) = app
            .call(key, Method::POST, "/v1/contracts", Some(register(&c2)))
            .await;
        assert_eq!(st, StatusCode::CREATED);
    }

    // Events: 100 days old and fresh, on both contracts.
    let now = Utc::now().timestamp();
    let old = now - 100 * 86_400;
    let page = vec![
        event(10, 0, &c1, old),
        event(10, 1, &c1, now),
        event(10, 2, &c2, old),
        event(10, 3, &c2, now),
    ];
    let cur = Cursor {
        ledger: 10,
        hash: [1; 32],
        close_time: Utc.timestamp_opt(now, 0).unwrap(),
    };
    s.commit_page(Network::Testnet, None, &cur, (10, &[]), &page, &[])
        .await
        .unwrap();

    // A sees its own contract only, within its 30-day retention.
    let (st, body) = app.get(&a, "/v1/events?network=testnet").await;
    assert_eq!(st, StatusCode::OK);
    let ids: Vec<&str> = body["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["10-0-1"]);
    let (st, _) = app
        .get(&a, &format!("/v1/events?network=testnet&contract={c2}"))
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (_, body) = app.get(&b, "/v1/events?network=testnet").await;
    assert_eq!(body["events"].as_array().unwrap().len(), 2);

    let (_, body) = app.get(&a, "/v1/contracts").await;
    assert_eq!(body.as_array().unwrap().len(), 1);
    assert_eq!(
        app.get(&a, &format!("/v1/contracts/testnet/{c2}")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.get(&b, &format!("/v1/contracts/testnet/{c2}")).await.0,
        StatusCode::OK
    );

    // Q has used its 2 events: event reads stop; management keeps working.
    let (st, body) = app.get(&q, "/v1/events?network=testnet").await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "quota_exceeded");
    assert_eq!(app.get(&q, "/v1/contracts").await.0, StatusCode::OK);
    let (_, acct) = app.get(&q, "/v1/account").await;
    assert_eq!(acct["events_this_month"], 2);
    assert_eq!(acct["plan"]["max_events_per_month"], 2);
    assert_eq!(acct["contracts"], 1);

    // Webhooks and backfill jobs belong to their tenant.
    let hook =
        json!({ "network": "testnet", "contract_id": c1.as_str(), "url": "http://example.com/h" });
    let (st, body) = app
        .call(&a, Method::POST, "/v1/webhooks", Some(hook.clone()))
        .await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    let hook_id = body["webhook"]["id"].as_i64().unwrap();
    let (st, body) = app.call(&a, Method::POST, "/v1/webhooks", Some(hook)).await;
    assert_eq!(
        (st, body["error"]["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("quota_exceeded"))
    );
    let (st, _) = app
        .call(&b, Method::POST, "/v1/webhooks", Some(json!({ "network": "testnet", "contract_id": c1.as_str(), "url": "http://example.com/h" })))
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "b has not registered c1");
    assert_eq!(
        app.get(&b, &format!("/v1/webhooks/{hook_id}")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.call(&b, Method::DELETE, &format!("/v1/webhooks/{hook_id}"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(app.get(&b, "/v1/webhooks").await.1, json!([]));
    assert_eq!(
        app.get(&a, &format!("/v1/webhooks/{hook_id}")).await.0,
        StatusCode::OK
    );

    let (st, body) = app
        .call(&b, Method::POST, "/v1/backfills", Some(json!({ "network": "testnet", "contract_id": c2.as_str(), "from_ledger": 1, "to_ledger": 5 })))
        .await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    let job = body["id"].as_i64().unwrap();
    assert_eq!(
        app.get(&a, &format!("/v1/backfills/{job}")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(app.get(&a, "/v1/backfills").await.1, json!([]));

    // Removing A's registration leaves B's indexing alone.
    assert_eq!(
        app.call(
            &a,
            Method::DELETE,
            &format!("/v1/contracts/testnet/{c2}"),
            None
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.call(
            &q,
            Method::DELETE,
            &format!("/v1/contracts/testnet/{c2}"),
            None
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert!(s.contract(Network::Testnet, &c2).await.unwrap().is_some());

    // Request metering, flushed to the usage table.
    app.state.tenancy.flush(s).await;
    let (st, usage) = app.get(&a, "/v1/usage").await;
    assert_eq!(st, StatusCode::OK);
    let month = usage.as_array().unwrap().last().unwrap();
    assert_eq!(month["month"], Utc::now().format("%Y-%m").to_string());
    assert!(month["metrics"]["api_requests"].as_u64().unwrap() >= 10);
    assert_eq!(month["metrics"]["events_indexed"], 2);
    assert_eq!(
        app.get(&a, "/v1/usage?from=2026-13").await.0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn rate_limits_keys_and_suspension() {
    let app = start(true, &[]).await;
    let s = &app.store;
    s.upsert_plan(&Plan {
        id: "slow".into(),
        rate_limit_per_sec: Some(1),
        rate_limit_burst: Some(2),
        ..Plan::default()
    })
    .await
    .unwrap();
    let r = app.tenant("r", "slow").await;
    assert_eq!(app.get(&r, "/v1/account").await.0, StatusCode::OK);
    assert_eq!(app.get(&r, "/v1/account").await.0, StatusCode::OK);
    let res = app.send(&r, Method::GET, "/v1/account", None).await;
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(res.headers()["retry-after"], "1");
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(app.get(&r, "/v1/account").await.0, StatusCode::OK);

    // Keys are managed by the tenant; a revoked key stops working at once on this server.
    let k = app.tenant("k", "unlimited").await;
    let (st, body) = app
        .call(
            &k,
            Method::POST,
            "/v1/keys",
            Some(json!({ "name": "second" })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    let second = body["key"].as_str().unwrap().to_owned();
    let id = body["api_key"]["id"].as_i64().unwrap();
    assert_eq!(app.get(&second, "/v1/account").await.1["name"], "k");
    let (_, keys) = app.get(&k, "/v1/keys").await;
    assert_eq!(keys.as_array().unwrap().len(), 2);
    assert!(
        keys.to_string().find(&second).is_none(),
        "keys are never listed"
    );
    let other = app.tenant("other", "unlimited").await;
    assert_eq!(
        app.call(&other, Method::DELETE, &format!("/v1/keys/{id}"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.call(&k, Method::DELETE, &format!("/v1/keys/{id}"), None)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        app.get(&second, "/v1/account").await.0,
        StatusCode::UNAUTHORIZED
    );

    // Suspension applies once the cached tenant expires; here the cache is fresh, so
    // check with a key that has not been used yet.
    let t = s.tenant_by_name("k").await.unwrap().unwrap();
    let (_, unused) = s.create_api_key(t.id, "x").await.unwrap();
    s.update_tenant(
        t.id,
        &tide_store::TenantUpdate {
            status: Some(tide_store::TenantStatus::Suspended),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (st, body) = app.get(&unused, "/v1/account").await;
    assert_eq!(
        (st, body["error"]["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("forbidden"))
    );
}

#[tokio::test]
async fn single_tenant_mode_uses_the_default_tenant() {
    let app = start(false, &["tok"]).await;
    assert_eq!(
        app.get("nope", "/v1/account").await.0,
        StatusCode::UNAUTHORIZED
    );
    let (st, acct) = app.get("tok", "/v1/account").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(acct["name"], "default");
    assert_eq!(acct["plan"]["id"], "unlimited");
    assert_eq!(acct["plan"]["max_contracts"], Value::Null);
    let (st, _) = app
        .call(
            "tok",
            Method::POST,
            "/v1/contracts",
            Some(register(&contract(1))),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, body) = app.get("tok", "/v1/keys").await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
    // Not metered: single-tenant mode has no billing.
    app.state.tenancy.flush(&app.store).await;
    assert_eq!(app.get("tok", "/v1/usage").await.1, json!([]));
}
