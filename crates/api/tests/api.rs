#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use futures::StreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};
use tide_api::models::{EventDto, EventPage};
use tide_api::{ApiConfig, AppState};
use tide_core::{ContractAddress, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{Cursor, NewEvent, Store};
use tokio_util::sync::CancellationToken;

const TOKEN: &str = "s3cret";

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

async fn start(tokens: &[&str], stream_poll: Duration) -> App {
    let db = TestDb::start().await.unwrap();
    let store = Arc::new(Store::from_pool(db.store.pool().clone()));
    let cancel = CancellationToken::new();
    let cfg = ApiConfig {
        tokens: tokens.iter().map(|t| (*t).to_owned()).collect(),
        stream_poll,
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
    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        self.http
            .get(format!("{}{path}", self.base))
            .bearer_auth(TOKEN)
    }

    async fn page(&self, query: &str) -> EventPage {
        let r = self
            .get(&format!("/v1/events?{query}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "{}", r.text().await.unwrap());
        r.json().await.unwrap()
    }
}

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn cursor(ledger: u32) -> Cursor {
    Cursor {
        ledger,
        hash: [ledger as u8; 32],
        close_time: Utc
            .timestamp_opt(1_700_000_000 + i64::from(ledger) * 5, 0)
            .unwrap(),
    }
}

fn event(ledger: u32, tx: u32, idx: u32, c: &ContractAddress, name: &str, to: &str) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: tx,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: cursor(ledger).close_time,
        event_type: "contract",
        name: Some(name.into()),
        topics: json!([name, "GFROM", to]),
        data: json!("1"),
        event_xdr: vec![0xAB, ledger as u8],
        wasm_hash: Some([7; 32]),
        decode_mode: "generic",
        fields: None,
        spec_event: None,
    }
}

/// Ledgers 100..=104, 3 events each across two contracts and two names.
async fn seed(store: &Store) -> Vec<String> {
    let (a, b) = (contract(1), contract(2));
    let mut prev = None;
    let mut ids = Vec::new();
    for l in 100..=104 {
        let evs = vec![
            event(l, 0, 0, &a, "transfer", "GTO1"),
            event(l, 0, 1, &b, "mint", "GTO2"),
            event(l, 1, 0, &a, "transfer", "GTO2"),
        ];
        ids.extend(
            evs.iter()
                .map(|e| format!("{}-{}-{}", e.ledger, e.tx_index, e.event_index)),
        );
        let next = cursor(l);
        store
            .commit_page(Network::Testnet, prev.as_ref(), &next, (1, &[]), &evs, &[])
            .await
            .unwrap();
        prev = Some(next);
    }
    ids
}

#[tokio::test]
async fn auth_contracts_and_openapi() {
    let app = start(&[TOKEN, "other"], Duration::from_secs(5)).await;
    let url = |p: &str| format!("{}{p}", app.base);

    // Health and the OpenAPI document are public; everything under /v1 needs a token.
    assert_eq!(
        app.http.get(url("/health")).send().await.unwrap().status(),
        200
    );
    let doc: Value = app
        .http
        .get(url("/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(doc["paths"]["/v1/events/stream"].is_object());
    let r = app.http.get(url("/v1/contracts")).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        r.json::<Value>().await.unwrap()["error"]["code"],
        "unauthorized"
    );
    let r = app
        .http
        .get(url("/v1/contracts"))
        .bearer_auth("wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let r = app
        .http
        .get(url("/v1/contracts"))
        .bearer_auth("other")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    let c = contract(3).to_string();
    let post = |body: Value| {
        app.http
            .post(url("/v1/contracts"))
            .bearer_auth(TOKEN)
            .json(&body)
            .send()
    };
    let r = post(json!({"network": "testnet", "contract_id": c}))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CREATED);
    let got: Value = r.json().await.unwrap();
    assert_eq!(got["topic_filters"], json!([]));
    assert_eq!(got["executable"], Value::Null);

    // Re-registering replaces the filters.
    let filters = json!([["transfer", "*", "**"]]);
    let r = post(json!({"network": "testnet", "contract_id": c, "topic_filters": filters}))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let watched = app.store.watched_contracts(Network::Testnet).await.unwrap();
    assert_eq!(
        serde_json::to_value(&watched[0].topic_filters).unwrap(),
        filters
    );

    for bad in [
        json!({"network": "venus", "contract_id": c}),
        json!({"network": "testnet", "contract_id": "GABC"}),
        json!({"network": "testnet", "contract_id": c, "topic_filters": [["**", "x"]]}),
        json!({"network": "testnet"}),
    ] {
        let r = post(bad.clone()).await.unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "bad_request"
        );
    }

    let list: Vec<Value> = app
        .get("/v1/contracts")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.len(), 1);
    let path = format!("/v1/contracts/testnet/{c}");
    assert_eq!(app.get(&path).send().await.unwrap().status(), 200);
    let spec: Value = app
        .get(&format!("{path}/spec"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(spec["spec"], Value::Null);
    assert_eq!(spec["history"], json!([]));
    let del = || app.http.delete(url(&path)).bearer_auth(TOKEN).send();
    assert_eq!(del().await.unwrap().status(), StatusCode::NO_CONTENT);
    assert_eq!(del().await.unwrap().status(), StatusCode::NOT_FOUND);
    let r = app
        .get(&format!("/v1/specs/{}", "00".repeat(32)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn query_filters_and_pagination() {
    let app = start(&[], Duration::from_secs(5)).await;
    let ids = seed(&app.store).await;
    let a = contract(1).to_string();

    // Walking pages forward visits every event exactly once, in order.
    let mut seen = Vec::new();
    let mut q = "network=testnet&limit=4".to_owned();
    loop {
        let p = app.page(&q).await;
        seen.extend(p.events.iter().map(|e| e.id.clone()));
        match p.next_cursor {
            Some(c) => q = format!("network=testnet&limit=4&cursor={c}"),
            None => break,
        }
    }
    assert_eq!(seen, ids);

    // Descending from a cursor.
    let p = app
        .page("network=testnet&order=desc&limit=2&cursor=101-0-1")
        .await;
    let got: Vec<_> = p.events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(got, ["101-0-0", "100-1-0"]);

    // Contract, name, topic and ledger filters combine.
    let p = app
        .page(&format!(
            "network=testnet&contract={a}&topic2=GTO2&from_ledger=101&to_ledger=102"
        ))
        .await;
    let got: Vec<_> = p.events.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(got, ["101-1-0", "102-1-0"]);
    assert_eq!(app.page("network=testnet&name=mint").await.events.len(), 5);
    assert_eq!(
        app.page("network=testnet&topic0=mint&topic1=GFROM")
            .await
            .events
            .len(),
        5
    );
    assert!(
        app.page("network=testnet&topic0=nope")
            .await
            .events
            .is_empty()
    );
    assert!(app.page("network=mainnet").await.events.is_empty());

    // Time range: ledger L closes at 1_700_000_000 + 5L.
    let from = Utc
        .timestamp_opt(1_700_000_000 + 5 * 103, 0)
        .unwrap()
        .to_rfc3339();
    let p = app
        .page(&format!("network=testnet&from_time={}", urlenc(&from)))
        .await;
    assert_eq!(p.events.len(), 6);

    // XDR only on request.
    let p = app.page("network=testnet&limit=1").await;
    assert_eq!(p.events[0].xdr, None);
    assert_eq!(
        p.events[0].wasm_hash.as_deref(),
        Some("07".repeat(32).as_str())
    );
    let p = app.page("network=testnet&limit=1&include_xdr=true").await;
    assert_eq!(p.events[0].xdr.as_deref(), Some("q2Q="));

    for bad in [
        "",
        "network=venus",
        "network=testnet&limit=0",
        "network=testnet&limit=1001",
        "network=testnet&cursor=abc",
        "network=testnet&order=sideways",
        "network=testnet&from_ledger=5&to_ledger=4",
        "network=testnet&contract=GABC",
    ] {
        let r = app.get(&format!("/v1/events?{bad}")).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{bad}");
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["error"]["code"], "bad_request", "{bad}");
    }
}

fn urlenc(s: &str) -> String {
    s.replace('+', "%2B").replace(':', "%3A")
}

/// Reads `n` SSE `event` messages; returns (id, event) pairs.
async fn read_sse(resp: reqwest::Response, n: usize) -> Vec<(String, EventDto)> {
    let mut body = resp.bytes_stream();
    let mut buf = String::new();
    let mut out = Vec::new();
    while out.len() < n {
        let chunk = tokio::time::timeout(Duration::from_secs(10), body.next())
            .await
            .expect("timed out waiting for SSE")
            .expect("stream ended")
            .unwrap();
        buf.push_str(std::str::from_utf8(&chunk).unwrap());
        while let Some(end) = buf.find("\n\n") {
            let msg: String = buf.drain(..end + 2).collect();
            let (mut id, mut data, mut kind) = (None, String::new(), None);
            for line in msg.lines() {
                if let Some(v) = line.strip_prefix("id:") {
                    id = Some(v.trim().to_owned());
                } else if let Some(v) = line.strip_prefix("data:") {
                    data.push_str(v.trim_start());
                } else if let Some(v) = line.strip_prefix("event:") {
                    kind = Some(v.trim().to_owned());
                }
            }
            if kind.as_deref() == Some("event") {
                out.push((id.unwrap(), serde_json::from_str(&data).unwrap()));
            }
        }
    }
    out
}

#[tokio::test]
async fn stream_tails_live_events_and_resumes() {
    // Long poll interval: delivery must come from NOTIFY.
    let app = start(&[TOKEN], Duration::from_secs(60)).await;
    seed(&app.store).await;
    let a = contract(1).to_string();

    let r = app
        .http
        .get(format!("{}/v1/events/stream?network=testnet", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let r = app
        .get(&format!("/v1/events/stream?network=testnet&contract={a}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["content-type"], "text/event-stream");

    // Without a resume point only new events arrive.
    let store = app.store.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let evs = vec![
            event(105, 0, 0, &contract(1), "transfer", "GTO1"),
            event(105, 0, 1, &contract(2), "mint", "GTO1"),
            event(105, 2, 4, &contract(1), "burn", "GTO1"),
        ];
        store
            .commit_page(
                Network::Testnet,
                Some(&cursor(104)),
                &cursor(105),
                (1, &[]),
                &evs,
                &[],
            )
            .await
            .unwrap();
    });
    let got = read_sse(r, 2).await;
    writer.await.unwrap();
    let ids: Vec<_> = got.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["105-0-0", "105-2-4"]);
    assert_eq!(got[1].1.name.as_deref(), Some("burn"));
    assert_eq!(got[1].1.id, "105-2-4");

    // Reconnecting with Last-Event-ID continues right after it, including history.
    let r = app
        .get("/v1/events/stream?network=testnet&topic0=transfer")
        .header("Last-Event-ID", "103-1-0")
        .send()
        .await
        .unwrap();
    let got = read_sse(r, 3).await;
    let ids: Vec<_> = got.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["104-0-0", "104-1-0", "105-0-0"]);

    let r = app
        .get("/v1/events/stream?network=testnet&after=bogus")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn stream_falls_back_to_polling() {
    let app = start(&[], Duration::from_millis(200)).await;
    seed(&app.store).await;
    let r = app
        .get("/v1/events/stream?network=testnet&after=104-0-1")
        .send()
        .await
        .unwrap();
    // Write without NOTIFY, as if the notification were lost.
    sqlx::query(
        "INSERT INTO events (network, ledger, tx_index, event_index, op_index, stage, contract_id,
            tx_hash, tx_successful, close_time, event_type, name, topics, data, event_xdr, decode_mode)
         SELECT network, 104, 5, 0, op_index, stage, contract_id, tx_hash, tx_successful,
            close_time, event_type, 'late', topics, data, event_xdr, decode_mode
         FROM events WHERE network = 'testnet' AND ledger = 104 AND tx_index = 0 AND event_index = 0",
    )
    .execute(app.store.pool())
    .await
    .unwrap();
    let got = read_sse(r, 2).await;
    let ids: Vec<_> = got.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["104-1-0", "104-5-0"]);
}
