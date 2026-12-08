//! Per-network live ingestion loop over RPC `getLedgers`.
//!
//! Every page is validated, then its events and the new cursor are committed in one
//! transaction. On any error the cursor stays put and the page is retried, so a
//! restart or an outage never skips a ledger.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use metrics::{counter, gauge};
use rand::Rng;
use tide_core::Network;
use tide_store::{Cursor, ExecutableChange, Store, StoreError, WatchedContract};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::ledger::{LedgerError, process_page};
use crate::pipeline::{ExecState, decode_page, needed_hashes, unresolved_refs};
use crate::resolver::Resolver;
use crate::rpc::{RpcClient, RpcError};

#[derive(Debug, Clone)]
pub struct IngesterConfig {
    pub network: Network,
    /// Ledgers per `getLedgers` call.
    pub batch_size: u32,
    /// Wait between polls once caught up.
    pub poll_interval: Duration,
    /// First ledger when no cursor exists; defaults to the RPC's latest ledger.
    pub start_ledger: Option<u32>,
    pub max_backoff: Duration,
}

impl IngesterConfig {
    pub fn new(network: Network) -> Self {
        Self {
            network,
            batch_size: 10,
            poll_interval: Duration::from_secs(2),
            start_ledger: None,
            max_backoff: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("RPC {url} serves {got:?}, expected {expected:?}")]
    WrongNetwork {
        url: String,
        expected: &'static str,
        got: String,
    },
    #[error(
        "next ledger {next} is older than the RPC's oldest ledger {oldest}; \
         the missing range must be backfilled from the data lake"
    )]
    BehindRetention { next: u32, oldest: u32 },
    #[error(
        "RPC latest ledger {latest} is behind stored cursor {cursor}: \
         lagging RPC or a testnet reset"
    )]
    RpcBehindCursor { latest: u32, cursor: u32 },
    #[error("ledger parsing task failed: {0}")]
    Task(String),
}

impl IngestError {
    /// Fatal errors stop the ingester; everything else is retried.
    pub fn is_fatal(&self) -> bool {
        matches!(self, IngestError::WrongNetwork { .. })
    }

    fn kind(&self) -> &'static str {
        match self {
            IngestError::Rpc(_) => "rpc",
            IngestError::Store(_) => "store",
            IngestError::Ledger(_) => "continuity",
            IngestError::WrongNetwork { .. } => "wrong_network",
            IngestError::BehindRetention { .. } => "behind_retention",
            IngestError::RpcBehindCursor { .. } => "rpc_behind_cursor",
            IngestError::Task(_) => "task",
        }
    }
}

/// Outcome of one ingestion step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Committed this many ledgers.
    Progress(usize),
    /// No new ledgers yet.
    CaughtUp,
}

pub struct Ingester {
    cfg: IngesterConfig,
    rpc: Arc<RpcClient>,
    store: Arc<Store>,
    resolver: Resolver,
    cursor: Option<Cursor>,
    cursor_loaded: bool,
    network_verified: bool,
    known_latest: Option<u32>,
}

impl Ingester {
    pub fn new(cfg: IngesterConfig, rpc: Arc<RpcClient>, store: Arc<Store>) -> Self {
        Self {
            cfg,
            resolver: Resolver::new(rpc.clone(), store.clone()),
            rpc,
            store,
            cursor: None,
            cursor_loaded: false,
            network_verified: false,
            known_latest: None,
        }
    }

    pub fn cursor(&self) -> Option<&Cursor> {
        self.cursor.as_ref()
    }

    /// Runs until cancelled or a fatal error. Returns after the in-flight page settles.
    pub async fn run(mut self, cancel: CancellationToken) -> Result<(), IngestError> {
        let net = self.cfg.network.as_str();
        info!(network = net, rpc = self.rpc.url(), "ingester starting");
        let mut failures: u32 = 0;
        loop {
            if cancel.is_cancelled() {
                break;
            }
            let result = match self.verified_network().await {
                Ok(()) => self.step().await,
                Err(e) => Err(e),
            };
            let wait = match result {
                Ok(Step::Progress(n)) => {
                    failures = 0;
                    debug!(network = net, ledgers = n, "committed page");
                    Duration::ZERO
                }
                Ok(Step::CaughtUp) => {
                    failures = 0;
                    self.cfg.poll_interval
                }
                Err(e) if e.is_fatal() => {
                    error!(network = net, error = %e, "ingester stopped");
                    return Err(e);
                }
                Err(e) => {
                    failures = failures.saturating_add(1);
                    counter!("tide_ingest_errors_total", "network" => net, "kind" => e.kind())
                        .increment(1);
                    let wait = backoff(failures, self.cfg.max_backoff);
                    error!(network = net, error = %e, attempt = failures, retry_in = ?wait, "ingest step failed");
                    wait
                }
            };
            self.record_lag();
            if !wait.is_zero() {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(wait) => {}
                }
            }
        }
        info!(network = net, cursor = ?self.cursor.as_ref().map(|c| c.ledger), "ingester stopped");
        Ok(())
    }

    /// Fetches, validates and commits at most one page.
    pub async fn step(&mut self) -> Result<Step, IngestError> {
        let net = self.cfg.network;
        if !self.cursor_loaded {
            self.cursor = self.store.cursor(net).await?;
            self.cursor_loaded = true;
            match &self.cursor {
                Some(c) => info!(network = %net, ledger = c.ledger, "resuming from cursor"),
                None => info!(network = %net, "no cursor yet"),
            }
        }

        let start = match (&self.cursor, self.cfg.start_ledger) {
            (Some(c), _) => c.ledger.saturating_add(1),
            (None, Some(s)) => s,
            (None, None) => self.refresh_latest().await?,
        };

        // Avoid asking for ledgers that cannot exist yet.
        if self.known_latest.is_none_or(|l| start > l) {
            let latest = self.refresh_latest().await?;
            self.check_not_ahead(latest)?;
            if start > latest {
                return Ok(Step::CaughtUp);
            }
        }

        let page = match self.rpc.get_ledgers(start, self.cfg.batch_size).await {
            Ok(p) => p,
            Err(e @ RpcError::Rpc { .. }) => return self.classify(start, e).await,
            Err(e) => return Err(e.into()),
        };
        self.set_latest(page.latest_ledger);
        if page.ledgers.is_empty() {
            self.check_not_ahead(page.latest_ledger)?;
            return Ok(Step::CaughtUp);
        }

        let watched = self.resolve_new_contracts().await?;
        let mut state = ExecState::from_watched(&watched);
        let watch = state.watch_set(&watched);
        let prev = self.cursor.clone();
        let ledgers = tokio::task::spawn_blocking(move || {
            process_page(prev.as_ref(), start, &page.ledgers, &watch)
        })
        .await
        .map_err(|e| IngestError::Task(e.to_string()))??;

        let Some(next) = ledgers.last().map(|l| l.cursor.clone()) else {
            return Ok(Step::CaughtUp);
        };
        let count = ledgers.len();

        // Contracts switching to a CAP-85 reference we have not seen: read its current value.
        for (owner, tag) in unresolved_refs(&ledgers, &state) {
            let hash = self.resolver.tag_hash_str(&owner, &tag).await?;
            state.tags.insert((owner, tag), hash);
        }
        let mut uploads = HashMap::new();
        for l in &ledgers {
            uploads.extend(l.uploads.iter().map(|(k, v)| (*k, v.clone())));
        }
        let mut specs = HashMap::new();
        for hash in needed_hashes(&ledgers, &state) {
            if let Some(spec) = self.resolver.spec(&hash, &uploads).await? {
                specs.insert(hash, spec);
            }
        }
        let (events, changes) = decode_page(&ledgers, &mut state, &specs)?;
        for c in &changes {
            info!(network = %net, contract = %c.contract, ledger = c.ledger, kind = c.executable.kind(),
                  wasm = ?c.executable.wasm_hash().map(hex::encode), "contract executable changed");
        }

        let queued = match self
            .store
            .commit_page(net, self.cursor.as_ref(), &next, &events, &changes)
            .await
        {
            Ok(q) => q,
            Err(e) => {
                if matches!(e, StoreError::CursorConflict { .. }) {
                    self.cursor_loaded = false;
                }
                return Err(e.into());
            }
        };
        metrics::counter!("tide_webhook_enqueued_total", "network" => net.as_str())
            .increment(queued);

        let label = net.as_str();
        counter!("tide_ingest_ledgers_total", "network" => label).increment(count as u64);
        counter!("tide_ingest_events_total", "network" => label).increment(events.len() as u64);
        gauge!("tide_ingest_ledger", "network" => label).set(f64::from(next.ledger));
        gauge!("tide_ingest_stalled", "network" => label).set(0.0);
        self.cursor = Some(next);
        Ok(Step::Progress(count))
    }

    /// Loads watched contracts and resolves the executable of any registered since last step.
    async fn resolve_new_contracts(&self) -> Result<Vec<WatchedContract>, IngestError> {
        let net = self.cfg.network;
        let mut watched = self.store.watched_contracts(net).await?;
        for w in watched.iter_mut().filter(|w| w.executable.is_none()) {
            let (exec, modified) = self.resolver.executable(&w.contract).await?;
            let ledger = modified
                .or(self.cursor.as_ref().map(|c| c.ledger))
                .unwrap_or_default();
            info!(network = %net, contract = %w.contract, kind = exec.kind(),
                  wasm = ?exec.wasm_hash().map(hex::encode), "resolved contract executable");
            self.store
                .set_executable_from_rpc(
                    net,
                    &ExecutableChange {
                        contract: w.contract.clone(),
                        executable: exec.clone(),
                        ledger,
                    },
                )
                .await?;
            w.executable = Some(exec);
            w.executable_ledger = Some(ledger);
        }
        Ok(watched)
    }

    /// Confirms once per process that the RPC serves the configured network.
    async fn verified_network(&mut self) -> Result<(), IngestError> {
        if self.network_verified {
            return Ok(());
        }
        let info = self.rpc.get_network().await?;
        let expected = self.cfg.network.passphrase();
        if info.passphrase != expected {
            return Err(IngestError::WrongNetwork {
                url: self.rpc.url().to_owned(),
                expected,
                got: info.passphrase,
            });
        }
        info!(network = %self.cfg.network, protocol = info.protocol_version, "RPC network verified");
        self.network_verified = true;
        Ok(())
    }

    /// Explains a JSON-RPC error from `getLedgers` using the RPC's current range.
    async fn classify(&mut self, start: u32, err: RpcError) -> Result<Step, IngestError> {
        let health = self.rpc.get_health().await?;
        self.set_latest(health.latest_ledger);
        if start < health.oldest_ledger {
            gauge!("tide_ingest_stalled", "network" => self.cfg.network.as_str()).set(1.0);
            return Err(IngestError::BehindRetention {
                next: start,
                oldest: health.oldest_ledger,
            });
        }
        self.check_not_ahead(health.latest_ledger)?;
        if start > health.latest_ledger {
            return Ok(Step::CaughtUp);
        }
        Err(err.into())
    }

    async fn refresh_latest(&mut self) -> Result<u32, IngestError> {
        let health = self.rpc.get_health().await?;
        self.set_latest(health.latest_ledger);
        Ok(health.latest_ledger)
    }

    fn set_latest(&mut self, latest: u32) {
        self.known_latest = Some(latest);
        gauge!("tide_rpc_latest_ledger", "network" => self.cfg.network.as_str())
            .set(f64::from(latest));
    }

    fn check_not_ahead(&self, latest: u32) -> Result<(), IngestError> {
        match &self.cursor {
            Some(c) if c.ledger > latest => {
                warn!(network = %self.cfg.network, latest, cursor = c.ledger, "RPC is behind our cursor");
                Err(IngestError::RpcBehindCursor {
                    latest,
                    cursor: c.ledger,
                })
            }
            _ => Ok(()),
        }
    }

    fn record_lag(&self) {
        let Some(c) = &self.cursor else { return };
        let net = self.cfg.network.as_str();
        let secs = (Utc::now() - c.close_time).num_milliseconds() as f64 / 1000.0;
        gauge!("tide_ingest_lag_seconds", "network" => net).set(secs.max(0.0));
        if let Some(latest) = self.known_latest {
            gauge!("tide_ingest_lag_ledgers", "network" => net)
                .set(f64::from(latest.saturating_sub(c.ledger)));
        }
    }
}

/// Exponential backoff from 500 ms with jitter in [50%, 100%].
fn backoff(attempt: u32, max: Duration) -> Duration {
    let base = Duration::from_millis(500).saturating_mul(1u32 << attempt.min(16).saturating_sub(1));
    let capped = base.min(max);
    capped.mul_f64(rand::rng().random_range(0.5..=1.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_caps() {
        let max = Duration::from_secs(10);
        assert!(backoff(1, max) <= Duration::from_millis(500));
        assert!(backoff(3, max) >= Duration::from_millis(1000));
        assert!(backoff(30, max) <= max);
        assert!(backoff(30, max) >= max / 2);
    }
}
