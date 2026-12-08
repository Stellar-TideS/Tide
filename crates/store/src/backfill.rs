//! Backfill jobs: one contract's history over a ledger range, read newest first.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::Row;
use sqlx::postgres::PgRow;
use tide_core::{ContractAddress, EventPosition, Executable, Network};

use crate::contracts::{ExecutableChange, executable};
use crate::tenants::TENANT_CAN_RECEIVE;
use crate::webhooks::LeaseLost;
use crate::{
    INSERT_CHUNK, NewEvent, Result, Store, StoreError, insert_events, parse_contract,
    parse_network, to_u32,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobStatus {
    Pending,
    Running,
    Done,
    Failed,
    Cancelled,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "pending" => Self::Pending,
            "running" => Self::Running,
            "done" => Self::Done,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            other => return Err(StoreError::Corrupt(format!("job status {other}"))),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BackfillJob {
    pub id: i64,
    pub tenant_id: i64,
    pub network: Network,
    pub contract: ContractAddress,
    pub from_ledger: u32,
    /// `None` until resolved from the contract's `live_from`.
    pub to_ledger: Option<u32>,
    pub deliver_webhooks: bool,
    pub status: JobStatus,
    /// Highest ledger still to do.
    pub next_ledger: Option<u32>,
    /// Opaque executable state at the end of `next_ledger`, owned by the runner.
    pub exec_state: Option<serde_json::Value>,
    pub ledgers_done: u64,
    pub events_stored: u64,
    pub failures: u32,
    pub error: Option<String>,
    pub retry_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct NewBackfill {
    pub tenant_id: i64,
    pub network: Network,
    pub contract: ContractAddress,
    pub from_ledger: u32,
    pub to_ledger: Option<u32>,
    pub deliver_webhooks: bool,
}

/// A page of a job, ready to commit.
#[derive(Debug)]
pub struct BackfillPage<'a> {
    /// The page covered `low..=next_ledger`; the job continues at `low - 1`.
    pub low: u32,
    pub ledgers: u64,
    pub events: &'a [NewEvent],
    pub changes: &'a [ExecutableChange],
    /// Executable state at the end of `low - 1`.
    pub exec_state: serde_json::Value,
}

/// An event's new spec decoding.
#[derive(Debug, Clone)]
pub struct Redecoded {
    pub position: EventPosition,
    pub spec_event: Option<String>,
    pub fields: Option<serde_json::Value>,
}

/// Job counts by status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobCounts {
    pub pending: i64,
    pub running: i64,
    pub failed: i64,
}

const JOB_COLUMNS: &str = "id, tenant_id, network, contract_id, from_ledger, to_ledger, deliver_webhooks, \
     status, next_ledger, exec_state, ledgers_done, events_stored, failures, error, retry_at, \
     created_at, updated_at, started_at, finished_at";

fn job(r: &PgRow) -> Result<BackfillJob> {
    let opt_u32 = |c: &str| -> Result<Option<u32>> {
        r.try_get::<Option<i64>, _>(c)?
            .map(|v| to_u32(v, c))
            .transpose()
    };
    let count = |c: &str| -> Result<u64> {
        let v: i64 = r.try_get(c)?;
        u64::try_from(v).map_err(|_| StoreError::Corrupt(format!("{c} negative")))
    };
    Ok(BackfillJob {
        id: r.try_get("id")?,
        tenant_id: r.try_get("tenant_id")?,
        network: parse_network(&r.try_get::<String, _>("network")?)?,
        contract: parse_contract(&r.try_get::<String, _>("contract_id")?)?,
        from_ledger: to_u32(r.try_get("from_ledger")?, "from_ledger")?,
        to_ledger: opt_u32("to_ledger")?,
        deliver_webhooks: r.try_get("deliver_webhooks")?,
        status: JobStatus::parse(&r.try_get::<String, _>("status")?)?,
        next_ledger: opt_u32("next_ledger")?,
        exec_state: r.try_get("exec_state")?,
        ledgers_done: count("ledgers_done")?,
        events_stored: count("events_stored")?,
        failures: to_u32(r.try_get::<i32, _>("failures")?.into(), "failures")?,
        error: r.try_get("error")?,
        retry_at: r.try_get("retry_at")?,
        created_at: r.try_get("created_at")?,
        updated_at: r.try_get("updated_at")?,
        started_at: r.try_get("started_at")?,
        finished_at: r.try_get("finished_at")?,
    })
}

impl Store {
    pub async fn create_backfill(&self, j: &NewBackfill) -> Result<BackfillJob> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO backfill_jobs
                (network, contract_id, from_ledger, to_ledger, deliver_webhooks, tenant_id)
             VALUES ($1, $2, $3, $4, $5, $6) RETURNING {JOB_COLUMNS}"
        )))
        .bind(j.network.as_str())
        .bind(j.contract.as_str())
        .bind(i64::from(j.from_ledger))
        .bind(j.to_ledger.map(i64::from))
        .bind(j.deliver_webhooks)
        .bind(j.tenant_id)
        .fetch_one(self.pool())
        .await?;
        job(&r)
    }

    pub async fn backfill(&self, id: i64) -> Result<Option<BackfillJob>> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {JOB_COLUMNS} FROM backfill_jobs WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(job).transpose()
    }

    /// A tenant's jobs (every tenant's when `None`), newest first, before job id `before`.
    pub async fn backfills(
        &self,
        tenant_id: Option<i64>,
        network: Option<Network>,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<BackfillJob>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {JOB_COLUMNS} FROM backfill_jobs
             WHERE ($1::text IS NULL OR network = $1) AND ($2::bigint IS NULL OR id < $2)
               AND ($4::bigint IS NULL OR tenant_id = $4)
             ORDER BY id DESC LIMIT $3"
        )))
        .bind(network.map(Network::as_str))
        .bind(before)
        .bind(i64::from(limit))
        .bind(tenant_id)
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(job).collect()
    }

    /// Cancels a pending or running job. Returns the job, or `None` if it does not exist.
    /// A runner holding it stops at its next commit.
    pub async fn cancel_backfill(&self, id: i64) -> Result<Option<BackfillJob>> {
        sqlx::query(
            "UPDATE backfill_jobs SET status = 'cancelled', finished_at = now(), updated_at = now(),
                lease_owner = NULL, lease_until = NULL
             WHERE id = $1 AND status IN ('pending', 'running')",
        )
        .bind(id)
        .execute(self.pool())
        .await?;
        self.backfill(id).await
    }

    /// Puts a failed or cancelled job back in the queue, keeping its progress.
    pub async fn retry_backfill(&self, id: i64) -> Result<Option<BackfillJob>> {
        sqlx::query(
            "UPDATE backfill_jobs SET status = 'pending', failures = 0, error = NULL,
                retry_at = NULL, finished_at = NULL, updated_at = now()
             WHERE id = $1 AND status IN ('failed', 'cancelled')",
        )
        .bind(id)
        .execute(self.pool())
        .await?;
        self.backfill(id).await
    }

    /// Leases the oldest runnable job on one of `networks`.
    pub async fn claim_backfill(
        &self,
        owner: &str,
        lease: Duration,
        networks: &[Network],
    ) -> Result<Option<BackfillJob>> {
        let nets: Vec<&str> = networks.iter().map(|n| n.as_str()).collect();
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE backfill_jobs SET lease_owner = $1,
                lease_until = now() + make_interval(secs => $2),
                status = 'running', started_at = COALESCE(started_at, now()), updated_at = now()
             WHERE id = (
                SELECT j.id FROM backfill_jobs j
                JOIN tenants t ON t.id = j.tenant_id JOIN plans p ON p.id = t.plan_id
                WHERE j.status IN ('pending', 'running') AND j.network = ANY($3)
                  AND (j.lease_until IS NULL OR j.lease_until < now())
                  AND (j.retry_at IS NULL OR j.retry_at <= now())
                  AND {TENANT_CAN_RECEIVE}
                ORDER BY j.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED)
             RETURNING {JOB_COLUMNS}"
        )))
        .bind(owner)
        .bind(lease.as_secs_f64())
        .bind(&nets)
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(job).transpose()
    }

    /// Gives up a lease without changing progress.
    pub async fn release_backfill(&self, id: i64, owner: &str) -> Result<()> {
        sqlx::query(
            "UPDATE backfill_jobs SET lease_owner = NULL, lease_until = NULL
             WHERE id = $1 AND lease_owner = $2",
        )
        .bind(id)
        .bind(owner)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Sets where a job starts: its resolved end and the executable state there.
    pub async fn start_backfill(
        &self,
        id: i64,
        owner: &str,
        to_ledger: u32,
        exec_state: &serde_json::Value,
    ) -> Result<std::result::Result<(), LeaseLost>> {
        let r = sqlx::query(
            "UPDATE backfill_jobs SET to_ledger = $3, next_ledger = $3, exec_state = $4,
                updated_at = now()
             WHERE id = $1 AND lease_owner = $2 AND status = 'running'",
        )
        .bind(id)
        .bind(owner)
        .bind(i64::from(to_ledger))
        .bind(exec_state)
        .execute(self.pool())
        .await?;
        Ok(if r.rows_affected() == 1 {
            Ok(())
        } else {
            Err(LeaseLost(id))
        })
    }

    /// Stores a page's events and history and moves the job down, renewing the lease.
    /// Inserts are idempotent; executable changes are history only.
    pub async fn commit_backfill_page(
        &self,
        id: i64,
        owner: &str,
        lease: Duration,
        page: &BackfillPage<'_>,
    ) -> Result<std::result::Result<(), LeaseLost>> {
        let mut tx = self.pool().begin().await?;
        let r = sqlx::query(
            "SELECT network, tenant_id FROM backfill_jobs
             WHERE id = $1 AND lease_owner = $2 AND status = 'running' FOR UPDATE",
        )
        .bind(id)
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(r) = r else {
            tx.rollback().await?;
            return Ok(Err(LeaseLost(id)));
        };
        let network = parse_network(&r.try_get::<String, _>("network")?)?;
        let created = self.ensure_partitions(&mut tx, page.events).await?;
        let mut stored = 0u64;
        for chunk in page.events.chunks(INSERT_CHUNK) {
            stored += insert_events(&mut tx, network, chunk).await?;
        }
        for c in page.changes {
            crate::contracts::record_history(&mut tx, network, c, "backfill").await?;
        }
        crate::tenants::add_usage(
            &mut tx,
            r.try_get("tenant_id")?,
            crate::tenants::Metric::EventsBackfilled,
            page.events.len() as u64,
        )
        .await?;
        sqlx::query(
            "UPDATE backfill_jobs SET next_ledger = $2 - 1, exec_state = $3,
                ledgers_done = ledgers_done + $4, events_stored = events_stored + $5,
                failures = 0, error = NULL, retry_at = NULL,
                lease_until = now() + make_interval(secs => $6), updated_at = now()
             WHERE id = $1",
        )
        .bind(id)
        .bind(i64::from(page.low))
        .bind(&page.exec_state)
        .bind(i64::try_from(page.ledgers).unwrap_or(i64::MAX))
        .bind(i64::try_from(stored).unwrap_or(i64::MAX))
        .bind(lease.as_secs_f64())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.remember_partitions(created);
        Ok(Ok(()))
    }

    /// Marks a job done. If it delivers webhooks, queues its stored events for every
    /// active subscription on the contract, in one transaction so they go out in order.
    /// Returns the number of deliveries queued.
    pub async fn finish_backfill(
        &self,
        id: i64,
        owner: &str,
    ) -> Result<std::result::Result<u64, LeaseLost>> {
        let mut tx = self.pool().begin().await?;
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {JOB_COLUMNS} FROM backfill_jobs
             WHERE id = $1 AND lease_owner = $2 AND status = 'running' FOR UPDATE"
        )))
        .bind(id)
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(j) = r.as_ref().map(job).transpose()? else {
            tx.rollback().await?;
            return Ok(Err(LeaseLost(id)));
        };
        let queued = match (j.deliver_webhooks, j.to_ledger) {
            (true, Some(to)) => {
                crate::webhooks::enqueue_stored(&mut tx, j.network, &j.contract, j.from_ledger, to)
                    .await?
            }
            _ => 0,
        };
        sqlx::query(
            "UPDATE backfill_jobs SET status = 'done', finished_at = now(), updated_at = now(),
                lease_owner = NULL, lease_until = NULL, error = NULL, retry_at = NULL
             WHERE id = $1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Ok(queued))
    }

    /// Records a failed step. With `retry_at` the job is retried then; without, it fails.
    pub async fn fail_backfill(
        &self,
        id: i64,
        owner: &str,
        error: &str,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE backfill_jobs SET failures = failures + 1, error = $3, retry_at = $4,
                status = CASE WHEN $4::timestamptz IS NULL THEN 'failed' ELSE status END,
                finished_at = CASE WHEN $4::timestamptz IS NULL THEN now() ELSE finished_at END,
                lease_owner = NULL, lease_until = NULL, updated_at = now()
             WHERE id = $1 AND lease_owner = $2",
        )
        .bind(id)
        .bind(owner)
        .bind(error)
        .bind(retry_at)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Delays a job without counting a failure, e.g. while it waits for live ingestion.
    pub async fn defer_backfill(
        &self,
        id: i64,
        owner: &str,
        reason: &str,
        until: DateTime<Utc>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE backfill_jobs SET error = $3, retry_at = $4, lease_owner = NULL,
                lease_until = NULL, updated_at = now()
             WHERE id = $1 AND lease_owner = $2",
        )
        .bind(id)
        .bind(owner)
        .bind(reason)
        .bind(until)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    pub async fn backfill_counts(&self) -> Result<JobCounts> {
        let rows = sqlx::query(
            "SELECT status, count(*) AS n FROM backfill_jobs
             WHERE status IN ('pending', 'running', 'failed') GROUP BY status",
        )
        .fetch_all(self.pool())
        .await?;
        let mut c = JobCounts::default();
        for r in rows {
            let n: i64 = r.try_get("n")?;
            match r.try_get::<String, _>("status")?.as_str() {
                "pending" => c.pending = n,
                "running" => c.running = n,
                _ => c.failed = n,
            }
        }
        Ok(c)
    }

    /// First ledger live ingestion committed with the contract watched, if any yet.
    pub async fn live_from(
        &self,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<Option<u32>> {
        let v: Option<Option<i64>> = sqlx::query_scalar(
            "SELECT live_from FROM contracts WHERE network = $1 AND contract_id = $2",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .fetch_optional(self.pool())
        .await?;
        v.flatten().map(|l| to_u32(l, "live_from")).transpose()
    }

    /// The executable a contract ran at the end of `ledger`, from its recorded history.
    /// `exact` is false when no record is that old, and the oldest one is returned.
    pub async fn executable_at(
        &self,
        network: Network,
        contract: &ContractAddress,
        ledger: u32,
    ) -> Result<Option<(Executable, bool)>> {
        let rows = sqlx::query(
            "(SELECT true AS exact, kind AS executable_kind, wasm_hash, external_owner, external_tag
              FROM contract_executables
              WHERE network = $1 AND contract_id = $2 AND ledger <= $3
              ORDER BY ledger DESC, id DESC LIMIT 1)
             UNION ALL
             (SELECT false, kind, wasm_hash, external_owner, external_tag
              FROM contract_executables WHERE network = $1 AND contract_id = $2
              ORDER BY ledger, id LIMIT 1)",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .bind(i64::from(ledger))
        .fetch_all(self.pool())
        .await?;
        let Some(r) = rows.first() else {
            return Ok(None);
        };
        Ok(executable(r)?.map(|e| (e, r.try_get("exact").unwrap_or(false))))
    }
}

impl Store {
    /// Wasm hashes of a contract's events in `from..=to` that were not decoded with a spec
    /// although a spec declaring events is now stored for them.
    pub async fn redecode_candidates(
        &self,
        network: Network,
        contract: &ContractAddress,
        from: u32,
        to: u32,
    ) -> Result<Vec<[u8; 32]>> {
        let rows: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT DISTINCT e.wasm_hash FROM events e
             JOIN wasm_specs s ON s.wasm_hash = e.wasm_hash AND s.has_events
             WHERE e.network = $1 AND e.contract_id = $2 AND e.ledger BETWEEN $3 AND $4
               AND e.decode_mode <> 'spec'",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .bind(i64::from(from))
        .bind(i64::from(to))
        .fetch_all(self.pool())
        .await?;
        rows.into_iter()
            .map(|h| {
                <[u8; 32]>::try_from(h)
                    .map_err(|_| StoreError::Corrupt("wasm_hash is not 32 bytes".into()))
            })
            .collect()
    }

    /// Those events' XDR, in order, after `after` if given.
    pub async fn undecoded_events(
        &self,
        network: Network,
        contract: &ContractAddress,
        (from, to): (u32, u32),
        wasm_hash: &[u8; 32],
        after: Option<EventPosition>,
        limit: u32,
    ) -> Result<Vec<(EventPosition, Vec<u8>)>> {
        let after = after.unwrap_or(EventPosition {
            ledger: 0,
            tx_index: 0,
            event_index: 0,
        });
        let rows = sqlx::query(
            "SELECT ledger, tx_index, event_index, event_xdr FROM events
             WHERE network = $1 AND contract_id = $2 AND ledger BETWEEN $3 AND $4
               AND wasm_hash = $5 AND decode_mode <> 'spec'
               AND (ledger, tx_index, event_index) > ($6, $7, $8)
             ORDER BY ledger, tx_index, event_index LIMIT $9",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .bind(i64::from(from))
        .bind(i64::from(to))
        .bind(wasm_hash.as_slice())
        .bind(i64::from(after.ledger))
        .bind(i32::try_from(after.tx_index).unwrap_or(i32::MAX))
        .bind(i32::try_from(after.event_index).unwrap_or(i32::MAX))
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                Ok((
                    EventPosition {
                        ledger: to_u32(r.try_get("ledger")?, "ledger")?,
                        tx_index: to_u32(r.try_get::<i32, _>("tx_index")?.into(), "tx_index")?,
                        event_index: to_u32(
                            r.try_get::<i32, _>("event_index")?.into(),
                            "event_index",
                        )?,
                    },
                    r.try_get("event_xdr")?,
                ))
            })
            .collect()
    }

    /// Stores spec decodings for events. Returns how many changed.
    pub async fn set_spec_decoding(&self, network: Network, rows: &[Redecoded]) -> Result<u64> {
        let mut tx = self.pool().begin().await?;
        let mut n = 0;
        for r in rows {
            n += sqlx::query(
                "UPDATE events SET decode_mode = 'spec', spec_event = $5, fields = $6
                 WHERE network = $1 AND ledger = $2 AND tx_index = $3 AND event_index = $4",
            )
            .bind(network.as_str())
            .bind(i64::from(r.position.ledger))
            .bind(i32::try_from(r.position.tx_index).unwrap_or(i32::MAX))
            .bind(i32::try_from(r.position.event_index).unwrap_or(i32::MAX))
            .bind(&r.spec_event)
            .bind(&r.fields)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }
        tx.commit().await?;
        Ok(n)
    }
}
