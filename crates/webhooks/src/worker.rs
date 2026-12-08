//! The delivery worker: leases subscriptions and delivers their queued events in order.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use rand::Rng;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use serde::Serialize;
use tide_core::Network;
use tide_store::{
    AttemptRecord, EventDto, Lease, OutboxItem, Outcome, Store, StoreError, StoredEvent,
};
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::net::{PublicResolver, validate_url};
use crate::secret::SecretBox;
use crate::signature;

/// Bytes of an error response body kept in the delivery log.
const LOGGED_BODY: usize = 256;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Identifies this worker in leases.
    pub worker_id: String,
    /// Subscriptions delivered concurrently by this worker.
    pub concurrency: u32,
    /// How long a lease lasts without renewal; renewed before every request.
    pub lease: Duration,
    pub request_timeout: Duration,
    /// Attempts per event before it is dead-lettered.
    pub max_attempts: u32,
    pub backoff_base: Duration,
    pub backoff_cap: Duration,
    /// Consecutive failed attempts (across events) that disable a subscription.
    pub disable_after: u32,
    /// Re-check interval when no notification arrives; also how soon retries run.
    pub poll: Duration,
    /// Pending deliveries fetched per query.
    pub batch: u32,
    /// Refuse private and reserved addresses.
    pub block_private: bool,
    /// Delete delivered rows and log entries older than this.
    pub retain: Duration,
    /// After shutdown is requested, how long in-flight deliveries may take to finish.
    pub drain_timeout: Duration,
}

impl WorkerConfig {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            concurrency: 32,
            lease: Duration::from_secs(60),
            request_timeout: Duration::from_secs(10),
            max_attempts: 12,
            backoff_base: Duration::from_secs(5),
            backoff_cap: Duration::from_secs(3600),
            disable_after: 50,
            poll: Duration::from_secs(1),
            batch: 100,
            block_private: false,
            retain: Duration::from_secs(7 * 24 * 3600),
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// The request body.
#[derive(Debug, Serialize, serde::Deserialize)]
pub struct Payload {
    /// Idempotency key: `{network}:{event id}`. The same on every retry and replay.
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub subscription_id: i64,
    pub event: EventDto,
}

impl Payload {
    pub fn new(subscription_id: i64, network: Network, event: StoredEvent) -> Self {
        Self {
            id: format!("{network}:{}", event.position()),
            kind: "event".into(),
            subscription_id,
            event: EventDto::from(event),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("http client: {0}")]
    Client(#[from] reqwest::Error),
}

pub struct Worker {
    cfg: Arc<WorkerConfig>,
    store: Arc<Store>,
    secrets: SecretBox,
    http: reqwest::Client,
    wake: Option<broadcast::Receiver<Network>>,
}

/// Result of one HTTP attempt.
struct Sent {
    status: Option<StatusCode>,
    error: Option<String>,
    retry_after: Option<Duration>,
    elapsed: Duration,
}

impl Worker {
    pub fn new(
        cfg: WorkerConfig,
        store: Arc<Store>,
        secrets: SecretBox,
    ) -> Result<Self, WorkerError> {
        let mut b = reqwest::Client::builder()
            .timeout(cfg.request_timeout)
            .connect_timeout(cfg.request_timeout)
            // A redirect could lead to an internal address; endpoints must answer directly.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("Tide-Webhooks/", env!("CARGO_PKG_VERSION")));
        if cfg.block_private {
            b = b.dns_resolver(PublicResolver);
        }
        Ok(Self {
            cfg: Arc::new(cfg),
            store,
            secrets,
            http: b.build()?,
            wake: None,
        })
    }

    /// Wake on these notifications (new events) instead of waiting for the next poll.
    pub fn with_wake(mut self, rx: broadcast::Receiver<Network>) -> Self {
        self.wake = Some(rx);
        self
    }

    /// Delivers until `cancel`; then lets in-flight deliveries finish within the drain timeout.
    pub async fn run(mut self, cancel: CancellationToken) -> Result<(), WorkerError> {
        let mut tasks: JoinSet<()> = JoinSet::new();
        let mut last_prune: Option<Instant> = None;
        info!(worker = %self.cfg.worker_id, "webhook worker started");
        while !cancel.is_cancelled() {
            let free = self.cfg.concurrency.saturating_sub(tasks.len() as u32);
            if free > 0 {
                match self
                    .store
                    .claim_subscriptions(&self.cfg.worker_id, self.cfg.lease, free)
                    .await
                {
                    Ok(leases) => {
                        for lease in leases {
                            let d = Deliverer {
                                cfg: self.cfg.clone(),
                                store: self.store.clone(),
                                secrets: self.secrets.clone(),
                                http: self.http.clone(),
                                stop: cancel.clone(),
                            };
                            tasks.spawn(d.run(lease));
                        }
                    }
                    Err(e) => warn!(error = %e, "claiming subscriptions failed"),
                }
            }
            if last_prune.is_none_or(|t| t.elapsed() > Duration::from_secs(600)) {
                last_prune = Some(Instant::now());
                match self.store.prune_deliveries(self.cfg.retain).await {
                    Ok((o, l)) if o + l > 0 => debug!(outbox = o, log = l, "pruned deliveries"),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "pruning deliveries failed"),
                }
            }
            self.report_depth().await;
            let wake = async {
                match self.wake.as_mut() {
                    Some(rx) => {
                        let _ = rx.recv().await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = cancel.cancelled() => {}
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                () = wake => {}
                () = tokio::time::sleep(self.cfg.poll) => {}
            }
        }
        info!(
            in_flight = tasks.len(),
            "webhook worker stopping; finishing in-flight deliveries"
        );
        let drained = tokio::time::timeout(self.cfg.drain_timeout, async {
            while tasks.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            warn!(
                left = tasks.len(),
                "drain timeout; abandoning deliveries (they will be retried)"
            );
            tasks.abort_all();
        }
        Ok(())
    }

    async fn report_depth(&self) {
        if let Ok(d) = self.store.queue_depth().await {
            metrics::gauge!("tide_webhook_queue_pending").set(d.pending as f64);
            metrics::gauge!("tide_webhook_queue_dead").set(d.dead as f64);
        }
    }
}

/// Delivers one leased subscription's queue, in order, until it is empty, backs off,
/// is disabled, or the worker stops.
struct Deliverer {
    cfg: Arc<WorkerConfig>,
    store: Arc<Store>,
    secrets: SecretBox,
    http: reqwest::Client,
    stop: CancellationToken,
}

impl Deliverer {
    async fn run(self, lease: Lease) {
        let id = lease.subscription.id;
        let owner = self.cfg.worker_id.clone();
        if let Err(e) = self.deliver_all(lease).await {
            warn!(subscription = id, error = %e, "delivery loop failed; will retry");
        }
        if let Err(e) = self.store.release_lease(id, &owner).await {
            warn!(subscription = id, error = %e, "releasing lease failed; it will expire");
        }
    }

    async fn deliver_all(&self, lease: Lease) -> Result<(), StoreError> {
        let sub = &lease.subscription;
        let owner = self.cfg.worker_id.as_str();
        let secret = match self.secrets.decrypt(&lease.secret) {
            Ok(s) => s,
            Err(e) => {
                // Not the endpoint's fault: leave it active and retry later.
                warn!(subscription = sub.id, error = %e, "cannot decrypt secret");
                return Ok(());
            }
        };
        let mut failures = sub.consecutive_failures;
        loop {
            let items = self
                .store
                .pending_deliveries(sub.id, self.cfg.batch)
                .await?;
            if items.is_empty() {
                return Ok(());
            }
            for item in items {
                // Finish the current delivery on shutdown, but start no new ones.
                if self.stop.is_cancelled() {
                    return Ok(());
                }
                if !self
                    .store
                    .renew_lease(sub.id, owner, self.cfg.lease)
                    .await?
                {
                    return Ok(());
                }
                let attempt = item.attempts + 1;
                let sent = self
                    .send(sub.id, sub.network, &sub.url, &secret, item)
                    .await;
                let (position, sent) = sent;
                let ok = sent.status.is_some_and(|s| s.is_success());
                let mut disable = None;
                let outcome = if ok {
                    failures = 0;
                    Outcome::Delivered
                } else {
                    failures += 1;
                    if sent.status == Some(StatusCode::GONE) {
                        disable = Some("endpoint returned 410 Gone".to_owned());
                    } else if failures >= self.cfg.disable_after {
                        disable = Some(format!(
                            "{failures} consecutive failed attempts; last: {}",
                            sent.error.as_deref().unwrap_or("unknown error")
                        ));
                    }
                    if attempt >= self.cfg.max_attempts {
                        Outcome::Dead
                    } else {
                        let wait = backoff(&self.cfg, attempt).max(
                            sent.retry_after
                                .unwrap_or_default()
                                .min(self.cfg.backoff_cap),
                        );
                        Outcome::Retry {
                            retry_at: Utc::now()
                                + chrono::Duration::from_std(wait).unwrap_or(chrono::Duration::MAX),
                        }
                    }
                };
                let rec = AttemptRecord {
                    position,
                    attempt,
                    outcome,
                    status_code: sent.status.map(|s| s.as_u16()),
                    error: sent.error.as_deref(),
                    duration: sent.elapsed,
                    disable: disable.as_deref(),
                };
                if self
                    .store
                    .record_attempt(sub.id, owner, &rec)
                    .await?
                    .is_err()
                {
                    // Another worker owns it now; it will redeliver if needed.
                    return Ok(());
                }
                let result = match outcome {
                    Outcome::Delivered => "delivered",
                    Outcome::Retry { .. } => "retry",
                    Outcome::Dead => "dead",
                };
                metrics::counter!("tide_webhook_attempts_total", "result" => result).increment(1);
                metrics::histogram!("tide_webhook_attempt_seconds")
                    .record(sent.elapsed.as_secs_f64());
                if let Some(reason) = &disable {
                    metrics::counter!("tide_webhook_disabled_total").increment(1);
                    warn!(subscription = sub.id, reason, "subscription disabled");
                    return Ok(());
                }
                if matches!(outcome, Outcome::Retry { .. }) {
                    debug!(subscription = sub.id, %position, attempt, "delivery failed; backing off");
                    return Ok(());
                }
            }
        }
    }

    async fn send(
        &self,
        id: i64,
        network: Network,
        url: &str,
        secret: &str,
        item: OutboxItem,
    ) -> (tide_core::EventPosition, Sent) {
        let position = item.position;
        let start = Instant::now();
        let fail = |error: String| Sent {
            status: None,
            error: Some(error),
            retry_after: None,
            elapsed: start.elapsed(),
        };
        let Some(event) = item.event else {
            return (position, fail("event is no longer stored".into()));
        };
        let payload = Payload::new(id, network, event);
        let body = match serde_json::to_vec(&payload) {
            Ok(b) => b,
            Err(e) => return (position, fail(format!("encode payload: {e}"))),
        };
        // Re-checked on every send: the URL can be edited.
        if let Err(e) = validate_url(url, self.cfg.block_private) {
            return (position, fail(e.to_string()));
        }
        let ts = Utc::now().timestamp();
        let mut headers = HeaderMap::new();
        let pairs = [
            ("tide-signature", signature::sign(secret, ts, &body)),
            ("tide-event-id", position.to_string()),
            ("idempotency-key", payload.id.clone()),
            ("tide-delivery-attempt", (item.attempts + 1).to_string()),
            ("tide-subscription-id", id.to_string()),
        ];
        for (k, v) in pairs {
            if let Ok(v) = v.parse() {
                headers.insert(k, v);
            }
        }
        headers.insert(
            CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/json"),
        );
        let res = self.http.post(url).headers(headers).body(body).send().await;
        let sent = match res {
            Ok(r) => {
                let status = r.status();
                let retry_after = r
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .map(Duration::from_secs);
                let error = if status.is_success() {
                    None
                } else {
                    let text = r.text().await.unwrap_or_default();
                    let snippet: String = text.chars().take(LOGGED_BODY).collect();
                    Some(if snippet.is_empty() {
                        format!("HTTP {}", status.as_u16())
                    } else {
                        format!("HTTP {}: {snippet}", status.as_u16())
                    })
                };
                Sent {
                    status: Some(status),
                    error,
                    retry_after,
                    elapsed: start.elapsed(),
                }
            }
            Err(e) => fail(describe(&e)),
        };
        (position, sent)
    }
}

/// A short, useful description of a request error, including its cause.
fn describe(e: &reqwest::Error) -> String {
    use std::error::Error;
    let kind = if e.is_timeout() {
        "timeout"
    } else if e.is_connect() {
        "connect error"
    } else {
        "request error"
    };
    let mut cause = e.source();
    let mut root = None;
    while let Some(c) = cause {
        root = Some(c.to_string());
        cause = c.source();
    }
    match root {
        Some(r) => format!("{kind}: {r}"),
        None => format!("{kind}: {e}"),
    }
}

/// Exponential backoff for the given (1-based) attempt, with jitter in [50%, 100%].
pub fn backoff(cfg: &WorkerConfig, attempt: u32) -> Duration {
    let exp = cfg
        .backoff_base
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
    exp.min(cfg.backoff_cap)
        .mul_f64(rand::rng().random_range(0.5..=1.0))
}

pub fn describe_metrics() {
    use metrics::{describe_counter, describe_gauge, describe_histogram};
    describe_counter!(
        "tide_webhook_attempts_total",
        "Delivery attempts by result: delivered, retry or dead."
    );
    describe_histogram!("tide_webhook_attempt_seconds", "Delivery attempt duration.");
    describe_counter!(
        "tide_webhook_disabled_total",
        "Subscriptions disabled by the worker."
    );
    describe_gauge!(
        "tide_webhook_queue_pending",
        "Deliveries waiting to be sent."
    );
    describe_gauge!("tide_webhook_queue_dead", "Dead-lettered deliveries.");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_caps() {
        let cfg = WorkerConfig::new("t");
        for _ in 0..50 {
            let b1 = backoff(&cfg, 1);
            assert!(b1 >= Duration::from_millis(2500) && b1 <= Duration::from_secs(5));
            let b4 = backoff(&cfg, 4);
            assert!(b4 >= Duration::from_secs(20) && b4 <= Duration::from_secs(40));
            assert!(backoff(&cfg, 40) <= Duration::from_secs(3600));
        }
    }
}
