//! Backfill jobs: index one contract's past events from the data lake (or from RPC,
//! inside its retention window).
//!
//! A job walks its range from the newest ledger down, one page at a time. The
//! executables in effect at the top of the range are known from recorded history; each
//! page is rewound through the pre-images of instance and tag writes to get the ones in
//! effect at its first ledger, then decoded forwards. So every event is decoded with the
//! code that emitted it, even across upgrades nobody had seen before.
//!
//! Pages commit with their progress, so a job resumes where it stopped. Events already
//! stored are left as they are.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use metrics::{counter, gauge};
use serde_json::{Value, json};
use stellar_xdr::LedgerCloseMeta;
use tide_core::{ContractAddress, Executable, Network};
use tide_store::{BackfillJob, BackfillPage, Store, StoreError, WatchedContract};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::datalake::{DataLake, LakeError};
use crate::ledger::{LedgerError, ParsedLedger, WatchSet, process_metas, process_page};
use crate::pipeline::{ExecState, decode_page, needed_hashes, unresolved_refs};
use crate::resolver::Resolver;
use crate::rpc::{RpcClient, RpcError};

#[derive(Debug, Clone)]
pub struct BackfillConfig {
    /// Identifies this runner in leases.
    pub worker_id: String,
    /// Ledgers per page.
    pub batch_size: u32,
    /// How long a lease lasts without a commit.
    pub lease: Duration,
    /// Wait when no job is runnable.
    pub poll: Duration,
    /// Consecutive failed attempts before a job is marked failed.
    pub max_failures: u32,
    pub max_backoff: Duration,
}

impl BackfillConfig {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            batch_size: 64,
            lease: Duration::from_secs(300),
            poll: Duration::from_secs(5),
            max_failures: 10,
            max_backoff: Duration::from_secs(600),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error(transparent)]
    Resolve(#[from] crate::IngestError),
    #[error(transparent)]
    Lake(#[from] LakeError),
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("ledgers {from}-{to} are neither in the data lake nor in RPC retention")]
    Unavailable { from: u32, to: u32 },
    #[error("ledger {ledger} does not chain to ledger {next} read before it")]
    Chain { ledger: u32, next: u32 },
    #[error("saved job state is invalid: {0}")]
    State(String),
    #[error("ledger parsing task failed: {0}")]
    Task(String),
}

/// What a job needs from one network.
#[derive(Clone)]
pub struct NetworkSource {
    pub rpc: Arc<RpcClient>,
    pub lake: Option<Arc<DataLake>>,
}

pub struct Backfiller {
    cfg: BackfillConfig,
    store: Arc<Store>,
    sources: HashMap<Network, NetworkSource>,
}

/// Why a job stopped running on this runner.
enum Stop {
    Finished,
    /// Lease lost or job cancelled.
    Lost,
    /// Shutdown requested.
    Cancelled,
    /// Not runnable yet; try again later.
    Wait(&'static str),
    /// Cannot ever succeed.
    Fatal(String),
}

impl Backfiller {
    pub fn new(
        cfg: BackfillConfig,
        store: Arc<Store>,
        sources: HashMap<Network, NetworkSource>,
    ) -> Self {
        Self {
            cfg,
            store,
            sources,
        }
    }

    /// Runs jobs until `cancel`. A job in progress stops after its current page.
    pub async fn run(self, cancel: CancellationToken) -> Result<(), StoreError> {
        let networks: Vec<Network> = self.sources.keys().copied().collect();
        info!(worker = %self.cfg.worker_id, ?networks, "backfill runner started");
        while !cancel.is_cancelled() {
            self.report_counts().await;
            let job = match self
                .store
                .claim_backfill(&self.cfg.worker_id, self.cfg.lease, &networks)
                .await
            {
                Ok(j) => j,
                Err(e) => {
                    warn!(error = %e, "claiming a backfill job failed");
                    None
                }
            };
            match job {
                Some(job) => self.run_one(job, &cancel).await,
                None => {
                    tokio::select! {
                        () = cancel.cancelled() => {}
                        () = tokio::time::sleep(self.cfg.poll) => {}
                    }
                }
            }
        }
        info!("backfill runner stopped");
        Ok(())
    }

    /// Claims and runs jobs until none is runnable. For tests and one-shot use.
    pub async fn run_pending(&self) -> Result<usize, StoreError> {
        let networks: Vec<Network> = self.sources.keys().copied().collect();
        let cancel = CancellationToken::new();
        let mut n = 0;
        while let Some(job) = self
            .store
            .claim_backfill(&self.cfg.worker_id, self.cfg.lease, &networks)
            .await?
        {
            self.run_one(job, &cancel).await;
            n += 1;
        }
        Ok(n)
    }

    async fn run_one(&self, job: BackfillJob, cancel: &CancellationToken) {
        let (id, owner) = (job.id, self.cfg.worker_id.as_str());
        let net = job.network;
        info!(job = id, network = %net, contract = %job.contract, from = job.from_ledger,
              to = ?job.to_ledger, next = ?job.next_ledger, "backfill job running");
        let stop = match self.run_job(&job, cancel).await {
            Ok(s) => s,
            Err(e) => {
                counter!("tide_backfill_errors_total", "network" => net.as_str()).increment(1);
                let failures = job.failures.saturating_add(1);
                let retry = (failures < self.cfg.max_failures).then(|| {
                    Utc::now()
                        + chrono::Duration::from_std(backoff(failures, self.cfg.max_backoff))
                            .unwrap_or_default()
                });
                warn!(job = id, error = %e, failures, retry_at = ?retry, "backfill step failed");
                if let Err(e2) = self
                    .store
                    .fail_backfill(id, owner, &e.to_string(), retry)
                    .await
                {
                    warn!(job = id, error = %e2, "recording backfill failure failed");
                }
                return;
            }
        };
        let result = match stop {
            Stop::Finished | Stop::Lost => Ok(()),
            Stop::Cancelled => self.store.release_backfill(id, owner).await,
            Stop::Wait(reason) => {
                info!(job = id, reason, "backfill job waiting");
                let until = Utc::now() + chrono::Duration::seconds(30);
                self.store.defer_backfill(id, owner, reason, until).await
            }
            Stop::Fatal(reason) => {
                warn!(job = id, reason, "backfill job failed");
                self.store.fail_backfill(id, owner, &reason, None).await
            }
        };
        if let Err(e) = result {
            warn!(job = id, error = %e, "updating backfill job failed");
        }
    }

    async fn run_job(
        &self,
        job: &BackfillJob,
        cancel: &CancellationToken,
    ) -> Result<Stop, BackfillError> {
        let (id, owner, net) = (job.id, self.cfg.worker_id.as_str(), job.network);
        let Some(src) = self.sources.get(&net) else {
            return Ok(Stop::Wait("no source for this network"));
        };
        // The job indexes what its tenant registered, with the tenant's topic filters.
        let Some(watched) = self
            .store
            .tenant_contract(job.tenant_id, net, &job.contract)
            .await?
        else {
            return Ok(Stop::Fatal(
                "contract is no longer registered by the job's tenant".into(),
            ));
        };
        let resolver = Resolver::new(src.rpc.clone(), self.store.clone());

        // Where to start, and what the contract ran there.
        let (mut next, mut state_json, to) = match (job.next_ledger, &job.exec_state, job.to_ledger)
        {
            (Some(n), Some(s), Some(to)) => (n, s.clone(), to),
            _ => {
                let to = match job.to_ledger {
                    Some(t) => t,
                    None => match self.store.live_from(net, &job.contract).await? {
                        Some(l) => l.saturating_sub(1),
                        None => {
                            return Ok(Stop::Wait(
                                "waiting for live ingestion to pick up the contract",
                            ));
                        }
                    },
                };
                if to < job.from_ledger {
                    // Live ingestion already covers the whole range.
                    return match self.store.finish_backfill(id, owner).await? {
                        Ok(_) => Ok(Stop::Finished),
                        Err(_) => Ok(Stop::Lost),
                    };
                }
                let cursor = self.store.cursor(net).await?.map(|c| c.ledger);
                if cursor.is_none_or(|c| to > c) {
                    return Ok(Stop::Wait(
                        "waiting for live ingestion to pass the end of the range",
                    ));
                }
                let Some((exec, exact)) = self.store.executable_at(net, &job.contract, to).await?
                else {
                    return Ok(Stop::Wait(
                        "waiting for the contract's executable to be resolved",
                    ));
                };
                if !exact {
                    warn!(
                        job = id,
                        ledger = to,
                        "no executable recorded that early; using the oldest known"
                    );
                }
                let state = state_to_json(&ExecState::from_watched(&[WatchedContract {
                    executable: Some(exec),
                    ..watched.clone()
                }]));
                if self
                    .store
                    .start_backfill(id, owner, to, &state)
                    .await?
                    .is_err()
                {
                    return Ok(Stop::Lost);
                }
                (to, state, to)
            }
        };

        // `prev_hash` of the lowest ledger committed so far by this run.
        let mut anchor: Option<(u32, [u8; 32])> = None;
        while next >= job.from_ledger && next > 0 {
            if cancel.is_cancelled() {
                return Ok(Stop::Cancelled);
            }
            let low = next
                .saturating_sub(self.cfg.batch_size.saturating_sub(1))
                .max(job.from_ledger);
            let mut state = state_from_json(&state_json, &watched)?;
            let watch = watch_set(&state, &watched);
            let ledgers = self.fetch(src, low, next, watch).await?;
            if let (Some((n, prev_hash)), Some(last)) = (anchor, ledgers.last())
                && last.cursor.hash != prev_hash
            {
                return Err(BackfillError::Chain {
                    ledger: last.cursor.ledger,
                    next: n,
                });
            }

            state.rewind(&ledgers);
            let start_state = state.clone();
            for (o, t) in unresolved_refs(&ledgers, &state) {
                let hash = resolver.tag_hash_str(&o, &t).await?;
                state.tags.insert((o, t), hash);
            }
            let mut uploads = HashMap::new();
            for l in &ledgers {
                uploads.extend(l.uploads.iter().map(|(k, v)| (*k, v.clone())));
            }
            let mut specs = HashMap::new();
            for hash in needed_hashes(&ledgers, &state) {
                if let Some(spec) = resolver.spec(&hash, &uploads).await? {
                    specs.insert(hash, spec);
                }
            }
            let (events, changes) = decode_page(&ledgers, &mut state, &specs)?;
            let new_state = state_to_json(&start_state);
            let page = BackfillPage {
                low,
                ledgers: ledgers.len() as u64,
                events: &events,
                changes: &changes,
                exec_state: new_state.clone(),
            };
            if self
                .store
                .commit_backfill_page(id, owner, self.cfg.lease, &page)
                .await?
                .is_err()
            {
                return Ok(Stop::Lost);
            }
            counter!("tide_backfill_ledgers_total", "network" => net.as_str())
                .increment(ledgers.len() as u64);
            counter!("tide_backfill_events_total", "network" => net.as_str())
                .increment(events.len() as u64);
            anchor = ledgers.first().map(|l| (l.cursor.ledger, l.prev_hash));
            state_json = new_state;
            next = low.saturating_sub(1);
        }
        let fixed = self.redecode(job, to, &resolver).await?;
        if fixed > 0 {
            info!(
                job = id,
                events = fixed,
                "re-decoded events whose code was found later in the job"
            );
        }
        match self.store.finish_backfill(id, owner).await? {
            Ok(queued) => {
                info!(job = id, webhooks_queued = queued, "backfill job done");
                Ok(Stop::Finished)
            }
            Err(_) => Ok(Stop::Lost),
        }
    }

    /// Pages run newest first, so code uploaded in the range is found after later events
    /// needed it. Re-decodes the range's events whose code now has a spec with events.
    async fn redecode(
        &self,
        job: &BackfillJob,
        to: u32,
        resolver: &Resolver,
    ) -> Result<u64, BackfillError> {
        use stellar_xdr::{ContractEvent, Limits, ReadXdr};
        let (net, c) = (job.network, &job.contract);
        let range = (job.from_ledger, to);
        let mut fixed = 0;
        for hash in self
            .store
            .redecode_candidates(net, c, range.0, range.1)
            .await?
        {
            let Some(spec) = resolver.spec(&hash, &HashMap::new()).await? else {
                continue;
            };
            let mut after = None;
            loop {
                let rows = self
                    .store
                    .undecoded_events(net, c, range, &hash, after, 500)
                    .await?;
                let Some(last) = rows.last() else { break };
                after = Some(last.0);
                let mut updates = Vec::new();
                for (position, xdr) in rows {
                    let limits = Limits {
                        depth: crate::ledger::XDR_DEPTH_LIMIT,
                        len: xdr.len(),
                    };
                    let Ok(event) = ContractEvent::from_xdr(&xdr, limits) else {
                        continue;
                    };
                    let d = tide_decode::decode(&event, Some(&spec));
                    if d.mode == tide_decode::DecodeMode::Spec {
                        updates.push(tide_store::Redecoded {
                            position,
                            spec_event: d.spec_event,
                            fields: d.fields,
                        });
                    }
                }
                fixed += self.store.set_spec_decoding(net, &updates).await?;
            }
        }
        Ok(fixed)
    }

    /// Ledgers `low..=high`, validated: from the data lake if it has them all, else RPC.
    async fn fetch(
        &self,
        src: &NetworkSource,
        low: u32,
        high: u32,
        watch: WatchSet,
    ) -> Result<Vec<ParsedLedger>, BackfillError> {
        let count = high - low + 1;
        if let Some(lake) = &src.lake {
            let metas: Vec<LedgerCloseMeta> = lake.get_ledgers(low, count).await?;
            if metas.len() as u32 == count {
                return tokio::task::spawn_blocking(move || {
                    process_metas(None, low, &metas, &watch)
                })
                .await
                .map_err(|e| BackfillError::Task(e.to_string()))?
                .map_err(Into::into);
            }
        }
        let page = match src.rpc.get_ledgers(low, count).await {
            Ok(p) => p,
            Err(RpcError::Rpc { .. }) => {
                return Err(BackfillError::Unavailable {
                    from: low,
                    to: high,
                });
            }
            Err(e) => return Err(e.into()),
        };
        if page.ledgers.len() as u32 != count {
            return Err(BackfillError::Unavailable {
                from: low,
                to: high,
            });
        }
        tokio::task::spawn_blocking(move || process_page(None, low, &page.ledgers, &watch))
            .await
            .map_err(|e| BackfillError::Task(e.to_string()))?
            .map_err(Into::into)
    }

    async fn report_counts(&self) {
        if let Ok(c) = self.store.backfill_counts().await {
            gauge!("tide_backfill_jobs", "status" => "pending").set(c.pending as f64);
            gauge!("tide_backfill_jobs", "status" => "running").set(c.running as f64);
            gauge!("tide_backfill_jobs", "status" => "failed").set(c.failed as f64);
        }
    }
}

fn watch_set(state: &ExecState, watched: &WatchedContract) -> WatchSet {
    WatchSet {
        contracts: HashSet::from([*watched.contract.bytes()]),
        external_refs: state.tags.keys().cloned().collect(),
    }
}

/// Exponential backoff from 5 s with jitter in [50%, 100%].
fn backoff(attempt: u32, max: Duration) -> Duration {
    use rand::Rng;
    let base = Duration::from_secs(5).saturating_mul(1u32 << attempt.min(16).saturating_sub(1));
    base.min(max).mul_f64(rand::rng().random_range(0.5..=1.0))
}

fn exec_to_json(e: &Executable) -> Value {
    match e {
        Executable::Wasm { hash } => json!({"kind": "wasm", "hash": hex::encode(hash)}),
        Executable::StellarAsset => json!({"kind": "stellar_asset"}),
        Executable::ExternalRef { owner, tag, hash } => json!({
            "kind": "external_ref", "owner": owner, "tag": tag, "hash": hash.map(hex::encode)
        }),
        Executable::Missing => json!({"kind": "missing"}),
    }
}

fn hash_from(v: &Value) -> Result<Option<[u8; 32]>, BackfillError> {
    match v.as_str() {
        None => Ok(None),
        Some(s) => hex::decode(s)
            .ok()
            .and_then(|b| <[u8; 32]>::try_from(b).ok())
            .map(Some)
            .ok_or_else(|| BackfillError::State(format!("bad hash {s}"))),
    }
}

fn exec_from_json(v: &Value) -> Result<Executable, BackfillError> {
    let text = |k: &str| v[k].as_str().unwrap_or_default().to_owned();
    Ok(match v["kind"].as_str() {
        Some("wasm") => Executable::Wasm {
            hash: hash_from(&v["hash"])?
                .ok_or_else(|| BackfillError::State("wasm without hash".into()))?,
        },
        Some("stellar_asset") => Executable::StellarAsset,
        Some("external_ref") => Executable::ExternalRef {
            owner: text("owner"),
            tag: text("tag"),
            hash: hash_from(&v["hash"])?,
        },
        Some("missing") => Executable::Missing,
        other => return Err(BackfillError::State(format!("executable kind {other:?}"))),
    })
}

/// Saves executable state; registration filters are not saved (they are re-read).
pub fn state_to_json(s: &ExecState) -> Value {
    let mut contracts: Vec<(&[u8; 32], &Executable)> = s.contracts.iter().collect();
    contracts.sort_by_key(|(c, _)| **c);
    let mut tags: Vec<_> = s.tags.iter().collect();
    tags.sort_by(|a, b| a.0.cmp(b.0));
    json!({
        "contracts": contracts
            .into_iter()
            .map(|(c, e)| json!({"contract": ContractAddress::from_bytes(*c).to_string(), "executable": exec_to_json(e)}))
            .collect::<Vec<_>>(),
        "tags": tags
            .into_iter()
            .map(|((o, t), h)| json!({"owner": o, "tag": t, "hash": h.map(hex::encode)}))
            .collect::<Vec<_>>(),
    })
}

fn state_from_json(v: &Value, watched: &WatchedContract) -> Result<ExecState, BackfillError> {
    let mut s = ExecState::default();
    if !watched.topic_filters.is_empty() {
        s.filters
            .insert(*watched.contract.bytes(), watched.topic_filters.clone());
    }
    for c in v["contracts"].as_array().into_iter().flatten() {
        let addr: ContractAddress = c["contract"]
            .as_str()
            .unwrap_or_default()
            .parse()
            .map_err(|e| BackfillError::State(format!("{e}")))?;
        s.contracts
            .insert(*addr.bytes(), exec_from_json(&c["executable"])?);
    }
    for t in v["tags"].as_array().into_iter().flatten() {
        let key = (
            t["owner"].as_str().unwrap_or_default().to_owned(),
            t["tag"].as_str().unwrap_or_default().to_owned(),
        );
        s.tags.insert(key, hash_from(&t["hash"])?);
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips() {
        let c = ContractAddress::from_bytes([3; 32]);
        let w = WatchedContract {
            contract: c.clone(),
            executable: Some(Executable::ExternalRef {
                owner: "CABC".into(),
                tag: "events".into(),
                hash: Some([9; 32]),
            }),
            executable_ledger: None,
            topic_filters: Vec::new(),
        };
        let s = ExecState::from_watched(std::slice::from_ref(&w));
        let back = state_from_json(&state_to_json(&s), &w).unwrap();
        assert_eq!(back.contracts, s.contracts);
        assert_eq!(back.tags, s.tags);
    }
}
