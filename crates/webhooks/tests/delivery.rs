#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use serde_json::json;
use tide_core::{ContractAddress, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{Cursor, NewEvent, NewSubscription, Store, SubscriptionStatus};
use tide_webhooks::{Payload, SecretBox, Worker, WorkerConfig, signature};
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const KEY: [u8; 32] = [42; 32];

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn cursor(ledger: u32) -> Cursor {
    Cursor {
        ledger,
        hash: [ledger as u8; 32],
        close_time: Utc
            .timestamp_opt(1_700_000_000 + i64::from(ledger), 0)
            .unwrap(),
    }
}

fn event(ledger: u32, idx: u32, c: &ContractAddress) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: 0,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: cursor(ledger).close_time,
        event_type: "contract",
        name: Some("transfer".into()),
        topics: json!(["transfer", "GA", "GB"]),
        data: json!("7"),
        event_xdr: vec![1],
        wasm_hash: None,
        decode_mode: "generic",
        fields: None,
        spec_event: None,
    }
}

struct Env {
    store: Arc<Store>,
    secrets: SecretBox,
    _db: TestDb,
}

async fn env() -> Env {
    let db = TestDb::start().await.unwrap();
    Env {
        store: Arc::new(Store::from_pool(db.store.pool().clone())),
        secrets: SecretBox::new(KEY),
        _db: db,
    }
}

impl Env {
    async fn subscribe(&self, c: &ContractAddress, url: &str) -> (i64, String) {
        let secret = tide_webhooks::secret::generate();
        let sub = self
            .store
            .create_subscription(&NewSubscription {
                tenant_id: tide_store::DEFAULT_TENANT,
                network: Network::Testnet,
                contract: c.clone(),
                url: url.to_owned(),
                topic_filters: vec![],
                field_filters: vec![],
                secret: self.secrets.encrypt(&secret).unwrap(),
            })
            .await
            .unwrap();
        (sub.id, secret)
    }

    /// Commits ledgers `from..from+n`, one event per contract per ledger.
    async fn commit(&self, from: u32, n: u32, contracts: &[ContractAddress]) {
        let mut prev = self.store.cursor(Network::Testnet).await.unwrap();
        for l in from..from + n {
            let evs: Vec<NewEvent> = contracts
                .iter()
                .enumerate()
                .map(|(i, c)| event(l, i as u32, c))
                .collect();
            let next = cursor(l);
            self.store
                .commit_page(Network::Testnet, prev.as_ref(), &next, (1, &[]), &evs, &[])
                .await
                .unwrap();
            prev = Some(next);
        }
    }

    fn worker(&self, id: &str, tweak: impl FnOnce(&mut WorkerConfig)) -> Worker {
        let mut cfg = WorkerConfig::new(id);
        cfg.poll = Duration::from_millis(50);
        cfg.backoff_base = Duration::from_millis(40);
        cfg.backoff_cap = Duration::from_millis(200);
        cfg.request_timeout = Duration::from_secs(5);
        tweak(&mut cfg);
        Worker::new(cfg, self.store.clone(), self.secrets.clone()).unwrap()
    }

    async fn outcomes(&self, id: i64) -> Vec<(String, String)> {
        let mut log = self.store.delivery_log(id, None, 1000).await.unwrap();
        log.reverse();
        log.into_iter()
            .map(|l| (l.position.to_string(), l.outcome))
            .collect()
    }
}

async fn wait_for<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = Instant::now();
    while !f().await {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn event_ids(reqs: &[Request]) -> Vec<String> {
    reqs.iter()
        .map(|r| r.headers["tide-event-id"].to_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn delivers_in_order_with_signatures_and_idempotency_keys() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    let c = contract(1);
    let (id, secret) = e.subscribe(&c, &format!("{}/hook", server.uri())).await;
    e.commit(100, 5, &[c.clone(), contract(2)]).await;

    let cancel = CancellationToken::new();
    let run = tokio::spawn(e.worker("w1", |_| {}).run(cancel.clone()));
    wait_for("5 deliveries", || async {
        server.received_requests().await.unwrap_or_default().len() >= 5
    })
    .await;
    cancel.cancel();
    run.await.unwrap().unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        event_ids(&reqs),
        ["100-0-0", "101-0-0", "102-0-0", "103-0-0", "104-0-0"]
    );
    let now = Utc::now().timestamp();
    for r in &reqs {
        let sig = r.headers["tide-signature"].to_str().unwrap();
        assert!(
            signature::verify(&secret, sig, &r.body, now, 300),
            "bad signature"
        );
        assert!(!signature::verify("whsec_other", sig, &r.body, now, 300));
        assert_eq!(r.headers["content-type"], "application/json");
        assert_eq!(r.headers["tide-delivery-attempt"], "1");
        let p: Payload = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(p.id, format!("testnet:{}", p.event.id));
        assert_eq!(r.headers["idempotency-key"].to_str().unwrap(), p.id);
        assert_eq!(p.subscription_id, id);
        assert_eq!(p.event.contract_id, c.to_string());
        assert_eq!(p.event.data, json!("7"));
    }
    assert!(e.store.pending_deliveries(id, 10).await.unwrap().is_empty());
    assert_eq!(e.outcomes(id).await.len(), 5);
    assert_eq!(e.store.queue_depth().await.unwrap().pending, 0);
}

#[tokio::test]
async fn retries_keep_order_and_respect_backoff() {
    let e = env().await;
    let server = MockServer::start().await;
    // The first two requests fail; later ones succeed.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503).set_body_string("busy"))
        .up_to_n_times(2)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let c = contract(1);
    let (id, _) = e.subscribe(&c, &server.uri()).await;
    e.commit(100, 3, std::slice::from_ref(&c)).await;

    let cancel = CancellationToken::new();
    let run = tokio::spawn(e.worker("w1", |_| {}).run(cancel.clone()));
    wait_for("delivery", || async {
        e.store.pending_deliveries(id, 10).await.unwrap().is_empty()
    })
    .await;
    cancel.cancel();
    run.await.unwrap().unwrap();

    let reqs = server.received_requests().await.unwrap();
    // Later events wait for the head of the queue.
    assert_eq!(
        event_ids(&reqs),
        ["100-0-0", "100-0-0", "100-0-0", "101-0-0", "102-0-0"]
    );
    let attempts: Vec<_> = reqs
        .iter()
        .map(|r| {
            r.headers["tide-delivery-attempt"]
                .to_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(attempts, ["1", "2", "3", "1", "1"]);
    let log = e.store.delivery_log(id, None, 10).await.unwrap();
    let first = log.last().unwrap();
    assert_eq!(
        (first.outcome.as_str(), first.status_code),
        ("retry", Some(503))
    );
    assert_eq!(first.error.as_deref(), Some("HTTP 503: busy"));
    // Backoff separates the attempts (base 40 ms, jitter >= 50%).
    let t: Vec<_> = log.iter().rev().map(|l| l.attempted_at).collect();
    assert!((t[1] - t[0]).num_milliseconds() >= 20);
    assert_eq!(
        e.store
            .subscription(id)
            .await
            .unwrap()
            .unwrap()
            .consecutive_failures,
        0
    );
}

#[tokio::test]
async fn poison_event_is_dead_lettered_then_replayed() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("tide-event-id", "101-0-0"))
        .respond_with(ResponseTemplate::new(400))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let c = contract(1);
    let (id, _) = e.subscribe(&c, &server.uri()).await;
    e.commit(100, 3, std::slice::from_ref(&c)).await;

    let cancel = CancellationToken::new();
    let run = tokio::spawn(e.worker("w1", |c| c.max_attempts = 2).run(cancel.clone()));
    wait_for("queue drained", || async {
        e.store.pending_deliveries(id, 10).await.unwrap().is_empty()
    })
    .await;
    assert_eq!(
        e.outcomes(id).await,
        [
            ("100-0-0".into(), "delivered".into()),
            ("101-0-0".into(), "retry".into()),
            ("101-0-0".into(), "dead".into()),
            ("102-0-0".into(), "delivered".into()),
        ]
    );
    let dead = e.store.dead_letters(id, None, 10).await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].last_error.as_deref(), Some("HTTP 400"));

    // Fix the endpoint and replay.
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    assert_eq!(e.store.replay_dead_letters(id).await.unwrap(), 1);
    wait_for("replayed", || async {
        e.store.pending_deliveries(id, 10).await.unwrap().is_empty()
            && e.store.dead_letters(id, None, 10).await.unwrap().is_empty()
    })
    .await;
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(event_ids(&reqs), ["101-0-0"]);

    // Range replay sends delivered events again, same idempotency key.
    assert_eq!(e.store.replay_range(id, 100, 100).await.unwrap(), 1);
    wait_for("range replay", || async {
        server.received_requests().await.unwrap_or_default().len() == 2
    })
    .await;
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs[1].headers["idempotency-key"], "testnet:100-0-0");
    cancel.cancel();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn failing_endpoint_is_disabled_with_reason() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let gone = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(410))
        .mount(&gone)
        .await;
    let c = contract(1);
    let (failing, _) = e.subscribe(&c, &server.uri()).await;
    let (gone_id, _) = e.subscribe(&c, &gone.uri()).await;
    // Port 9 on localhost: connection refused.
    let (refused, _) = e.subscribe(&c, "http://127.0.0.1:9/hook").await;
    e.commit(100, 4, std::slice::from_ref(&c)).await;

    let cancel = CancellationToken::new();
    let run = tokio::spawn(
        e.worker("w1", |c| {
            c.max_attempts = 2;
            c.disable_after = 3;
        })
        .run(cancel.clone()),
    );
    wait_for("disabled", || async {
        let mut all = true;
        for id in [failing, gone_id, refused] {
            all &= e.store.subscription(id).await.unwrap().unwrap().status
                == SubscriptionStatus::Disabled;
        }
        all
    })
    .await;
    cancel.cancel();
    run.await.unwrap().unwrap();

    let s = e.store.subscription(failing).await.unwrap().unwrap();
    assert_eq!(
        s.disabled_reason.as_deref(),
        Some("3 consecutive failed attempts; last: HTTP 500")
    );
    // Two attempts on the first event (dead), one on the second; the rest stay queued.
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    assert_eq!(
        e.store.pending_deliveries(failing, 10).await.unwrap().len(),
        3
    );
    let g = e.store.subscription(gone_id).await.unwrap().unwrap();
    assert_eq!(
        g.disabled_reason.as_deref(),
        Some("endpoint returned 410 Gone")
    );
    assert_eq!(gone.received_requests().await.unwrap().len(), 1);
    let r = e.store.subscription(refused).await.unwrap().unwrap();
    assert!(
        r.disabled_reason
            .as_deref()
            .unwrap()
            .contains("connect error"),
        "{:?}",
        r.disabled_reason
    );
    // Disabled subscriptions get no new deliveries queued.
    e.commit(104, 1, std::slice::from_ref(&c)).await;
    assert_eq!(
        e.store.pending_deliveries(failing, 10).await.unwrap().len(),
        3
    );
}

#[tokio::test]
async fn shutdown_finishes_the_in_flight_delivery() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(800)))
        .mount(&server)
        .await;
    let c = contract(1);
    let (id, _) = e.subscribe(&c, &server.uri()).await;
    e.commit(100, 3, std::slice::from_ref(&c)).await;

    let cancel = CancellationToken::new();
    let run = tokio::spawn(e.worker("w1", |_| {}).run(cancel.clone()));
    wait_for("first request", || async {
        !server
            .received_requests()
            .await
            .unwrap_or_default()
            .is_empty()
    })
    .await;
    cancel.cancel();
    run.await.unwrap().unwrap();

    // The request in flight was completed and recorded; nothing new started.
    assert_eq!(
        e.outcomes(id).await,
        [("100-0-0".into(), "delivered".into())]
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert_eq!(e.store.pending_deliveries(id, 10).await.unwrap().len(), 2);
    // The lease was released, so another worker can continue at once.
    assert_eq!(
        e.store
            .claim_subscriptions("w2", Duration::from_secs(5), 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn concurrent_workers_keep_per_subscription_order() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(5)))
        .mount(&server)
        .await;
    let contracts: Vec<_> = (1..=3).map(contract).collect();
    let mut subs = Vec::new();
    for c in &contracts {
        subs.push(e.subscribe(c, &format!("{}/{c}", server.uri())).await.0);
    }
    let cancel = CancellationToken::new();
    let runs: Vec<_> = (0..3)
        .map(|i| {
            tokio::spawn(
                e.worker(&format!("w{i}"), |c| c.batch = 3)
                    .run(cancel.clone()),
            )
        })
        .collect();
    // Commit while workers run.
    e.commit(100, 20, &contracts).await;
    wait_for("all delivered", || async {
        server.received_requests().await.unwrap_or_default().len() >= 60
    })
    .await;
    cancel.cancel();
    for r in runs {
        r.await.unwrap().unwrap();
    }
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 60, "no duplicates with a healthy endpoint");
    for (i, c) in contracts.iter().enumerate() {
        let path = format!("/{c}");
        let got: Vec<String> = reqs
            .iter()
            .filter(|r| r.url.path() == path)
            .map(|r| r.headers["tide-event-id"].to_str().unwrap().to_owned())
            .collect();
        let want: Vec<String> = (100..120).map(|l| format!("{l}-0-{i}")).collect();
        assert_eq!(got, want, "order for {c}");
    }
    for id in subs {
        assert!(e.store.pending_deliveries(id, 10).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn private_addresses_are_refused_when_blocked() {
    let e = env().await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let c = contract(1);
    let (id, _) = e.subscribe(&c, &server.uri()).await;
    e.commit(100, 1, std::slice::from_ref(&c)).await;
    let cancel = CancellationToken::new();
    let run = tokio::spawn(
        e.worker("w1", |c| {
            c.block_private = true;
            c.max_attempts = 1;
        })
        .run(cancel.clone()),
    );
    wait_for("dead letter", || async {
        !e.store.dead_letters(id, None, 10).await.unwrap().is_empty()
    })
    .await;
    cancel.cancel();
    run.await.unwrap().unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    let dead = e.store.dead_letters(id, None, 10).await.unwrap();
    assert_eq!(
        dead[0].last_error.as_deref(),
        Some("URL points to a private or reserved address")
    );
}
