#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;

use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tide_api::{ApiConfig, AppState};
use tide_store::Store;
use tide_store::testing::TestDb;
use tokio_util::sync::CancellationToken;

const C: &str = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC";

async fn call(base: &str, m: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut r = reqwest::Client::new().request(m, format!("{base}{path}"));
    if let Some(b) = body {
        r = r.json(&b);
    }
    let r = r.send().await.unwrap();
    let status = r.status();
    (
        status,
        serde_json::from_str(&r.text().await.unwrap()).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn backfill_job_lifecycle() {
    let db = TestDb::start().await.unwrap();
    let store = Arc::new(Store::from_pool(db.store.pool().clone()));
    let cancel = CancellationToken::new();
    let state = AppState::new(store, &ApiConfig::default(), cancel.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(tide_api::serve(listener, state));
    let b = base.as_str();

    // Unregistered contract.
    let req = json!({"network": "testnet", "contract_id": C, "from_ledger": 100});
    let (s, body) = call(b, Method::POST, "/v1/backfills", Some(req.clone())).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{body}");

    // Registering with start_ledger queues a job ending at the live start.
    let (s, body) = call(
        b,
        Method::POST,
        "/v1/contracts",
        Some(
            json!({"network": "testnet", "contract_id": C, "start_ledger": 50,
                    "backfill_webhooks": true}),
        ),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "{body}");
    let first = body["backfill_job"].as_i64().unwrap();
    let (_, job) = call(b, Method::GET, &format!("/v1/backfills/{first}"), None).await;
    assert_eq!(job["from_ledger"], 50);
    assert_eq!(job["to_ledger"], Value::Null);
    assert_eq!(job["deliver_webhooks"], true);
    assert_eq!(job["status"], "pending");
    assert_eq!(job["progress"], Value::Null);
    // Listing contracts does not show a job id.
    let (_, list) = call(b, Method::GET, "/v1/contracts", None).await;
    assert!(list[0].get("backfill_job").is_none());

    let bad = json!({"network": "testnet", "contract_id": C, "from_ledger": 100, "to_ledger": 99});
    let (s, _) = call(b, Method::POST, "/v1/backfills", Some(bad)).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    let (s, job) = call(b, Method::POST, "/v1/backfills", Some(req)).await;
    assert_eq!(s, StatusCode::CREATED);
    let second = job["id"].as_i64().unwrap();
    assert_eq!(job["deliver_webhooks"], false);

    let (_, list) = call(b, Method::GET, "/v1/backfills?network=testnet", None).await;
    let ids: Vec<i64> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![second, first]);
    let (_, page) = call(
        b,
        Method::GET,
        &format!("/v1/backfills?before={second}"),
        None,
    )
    .await;
    assert_eq!(page.as_array().unwrap().len(), 1);

    // Only failed or cancelled jobs can be retried.
    let (s, _) = call(
        b,
        Method::POST,
        &format!("/v1/backfills/{second}/retry"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, job) = call(b, Method::DELETE, &format!("/v1/backfills/{second}"), None).await;
    assert_eq!(
        (s, job["status"].as_str()),
        (StatusCode::OK, Some("cancelled"))
    );
    let (_, job) = call(
        b,
        Method::POST,
        &format!("/v1/backfills/{second}/retry"),
        None,
    )
    .await;
    assert_eq!(job["status"], "pending");

    let (_, health) = call(b, Method::GET, "/health", None).await;
    assert_eq!(health["backfill_jobs"]["pending"], 2);
    let (s, _) = call(b, Method::GET, "/v1/backfills/999", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    cancel.cancel();
}
