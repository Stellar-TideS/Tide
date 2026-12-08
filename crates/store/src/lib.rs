//! PostgreSQL persistence for Tide.

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Postgres, QueryBuilder, Row, Transaction};
use tide_core::{ContractAddress, EventStage, Network};

mod backfill;
mod contracts;
mod events;
mod json;
mod webhooks;
pub use backfill::{BackfillJob, BackfillPage, JobCounts, JobStatus, NewBackfill, Redecoded};
pub use contracts::{ExecutableChange, WatchedContract};
pub use events::{EventQuery, Order};
pub use json::EventDto;
pub use webhooks::{
    AttemptLog, AttemptRecord, EncryptedSecret, Lease, LeaseLost, NewSubscription, OutboxItem,
    Outcome, QueueDepth, Subscription, SubscriptionStatus, SubscriptionUpdate,
};

/// Postgres channel notified with the network name when new events commit.
pub const NOTIFY_CHANNEL: &str = "tide_events";

/// Ledgers per `events` partition (about two months of mainnet at ~5 s per ledger).
pub const PARTITION_SIZE: u32 = 1_000_000;

/// Rows per multi-row insert; keeps bind parameters well under Postgres' 65535 limit.
pub(crate) const INSERT_CHUNK: usize = 1_000;

#[cfg(feature = "testing")]
pub mod testing;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    /// The cursor moved since it was read: another writer is ingesting this network.
    #[error("ingest cursor for {network} changed concurrently")]
    CursorConflict { network: Network },
    #[error("corrupt row: {0}")]
    Corrupt(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Last committed ledger for a network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    pub ledger: u32,
    pub hash: [u8; 32],
    pub close_time: DateTime<Utc>,
}

/// An event ready to insert.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEvent {
    pub ledger: u32,
    pub tx_index: u32,
    pub event_index: u32,
    pub op_index: Option<u32>,
    pub stage: EventStage,
    pub contract_id: ContractAddress,
    pub tx_hash: [u8; 32],
    pub tx_successful: bool,
    pub close_time: DateTime<Utc>,
    /// `contract` or `system`.
    pub event_type: &'static str,
    pub name: Option<String>,
    pub topics: Value,
    pub data: Value,
    pub event_xdr: Vec<u8>,
    pub wasm_hash: Option<[u8; 32]>,
    pub decode_mode: &'static str,
    /// Typed parameters from the spec or token decoder.
    pub fields: Option<Value>,
    /// Spec event type name when decoded from the spec.
    pub spec_event: Option<String>,
}

/// An event as read back from the database.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    pub network: Network,
    pub ledger: u32,
    pub tx_index: u32,
    pub event_index: u32,
    pub op_index: Option<u32>,
    pub stage: String,
    pub contract_id: String,
    pub tx_hash: String,
    pub tx_successful: bool,
    pub close_time: DateTime<Utc>,
    pub event_type: String,
    pub name: Option<String>,
    pub topics: Value,
    pub data: Value,
    pub decode_mode: String,
    pub fields: Option<Value>,
    pub spec_event: Option<String>,
    /// Hex wasm hash the event was decoded with.
    pub wasm_hash: Option<String>,
    /// Raw `ContractEvent` XDR, when requested.
    pub event_xdr: Option<Vec<u8>>,
}

impl StoredEvent {
    pub fn position(&self) -> tide_core::EventPosition {
        tide_core::EventPosition {
            ledger: self.ledger,
            tx_index: self.tx_index,
            event_index: self.event_index,
        }
    }
}

pub struct Store {
    pool: PgPool,
    /// Partition starts known to exist. Filled only after a commit succeeds.
    partitions: Mutex<HashSet<u32>>,
}

impl Store {
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(url)
            .await?;
        Ok(Self::from_pool(pool))
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self {
            pool,
            partitions: Mutex::new(HashSet::new()),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn migrate(&self) -> Result<()> {
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    /// Registers a contract. Returns false if it was already registered.
    pub async fn add_contract(&self, network: Network, contract: &ContractAddress) -> Result<bool> {
        let r = sqlx::query(
            "INSERT INTO contracts (network, contract_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() == 1)
    }

    /// Registers a contract or replaces its topic filters. Returns true if newly registered.
    pub async fn register_contract(
        &self,
        network: Network,
        contract: &ContractAddress,
        filters: &[tide_core::TopicFilter],
    ) -> Result<bool> {
        let filters = serde_json::to_value(filters)
            .map_err(|e| StoreError::Corrupt(format!("encode topic filters: {e}")))?;
        let created: bool = sqlx::query_scalar(
            "INSERT INTO contracts (network, contract_id, topic_filters) VALUES ($1, $2, $3)
             ON CONFLICT (network, contract_id)
             DO UPDATE SET topic_filters = EXCLUDED.topic_filters, updated_at = now()
             RETURNING (xmax = 0)",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .bind(filters)
        .fetch_one(&self.pool)
        .await?;
        Ok(created)
    }

    /// Unregisters a contract. Returns false if it was not registered. Stored events stay.
    pub async fn remove_contract(
        &self,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<bool> {
        let r = sqlx::query("DELETE FROM contracts WHERE network = $1 AND contract_id = $2")
            .bind(network.as_str())
            .bind(contract.as_str())
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected() == 1)
    }

    pub async fn cursor(&self, network: Network) -> Result<Option<Cursor>> {
        let row = sqlx::query(
            "SELECT ledger, ledger_hash, close_time FROM ingest_cursors WHERE network = $1",
        )
        .bind(network.as_str())
        .fetch_optional(&self.pool)
        .await?;
        let Some(r) = row else { return Ok(None) };
        let ledger: i64 = r.try_get("ledger")?;
        let hash: Vec<u8> = r.try_get("ledger_hash")?;
        Ok(Some(Cursor {
            ledger: to_u32(ledger, "ledger")?,
            hash: hash
                .try_into()
                .map_err(|_| StoreError::Corrupt("ledger_hash is not 32 bytes".into()))?,
            close_time: r.try_get("close_time")?,
        }))
    }

    /// Atomically inserts a page of events and executable changes, queues webhook
    /// deliveries for them, and advances the cursor from `prev` to `next`.
    /// `watched` is the page's first ledger and the contracts it was read for: those seen
    /// for the first time get `live_from` set to that ledger.
    /// Returns the number of deliveries queued.
    ///
    /// Event inserts are idempotent. The cursor only moves if it still equals `prev`,
    /// so two ingesters on one network cannot interleave.
    pub async fn commit_page(
        &self,
        network: Network,
        prev: Option<&Cursor>,
        next: &Cursor,
        (first, watched): (u32, &[ContractAddress]),
        events: &[NewEvent],
        changes: &[ExecutableChange],
    ) -> Result<u64> {
        let mut tx = self.pool.begin().await?;
        if !watched.is_empty() {
            let ids: Vec<&str> = watched.iter().map(|c| c.as_str()).collect();
            sqlx::query(
                "UPDATE contracts SET live_from = $3
                 WHERE network = $1 AND contract_id = ANY($2) AND live_from IS NULL",
            )
            .bind(network.as_str())
            .bind(&ids)
            .bind(i64::from(first))
            .execute(&mut *tx)
            .await?;
        }

        let created = self.ensure_partitions(&mut tx, events).await?;
        for chunk in events.chunks(INSERT_CHUNK) {
            insert_events(&mut tx, network, chunk).await?;
        }
        for c in changes {
            contracts::record_executable(&mut tx, network, c, "ledger").await?;
        }
        let queued = webhooks::enqueue(&mut tx, network, events).await?;

        let moved = match prev {
            None => sqlx::query(
                "INSERT INTO ingest_cursors (network, ledger, ledger_hash, close_time)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (network) DO NOTHING",
            )
            .bind(network.as_str())
            .bind(i64::from(next.ledger))
            .bind(next.hash.as_slice())
            .bind(next.close_time)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
            Some(p) => sqlx::query(
                "UPDATE ingest_cursors
                 SET ledger = $2, ledger_hash = $3, close_time = $4, updated_at = now()
                 WHERE network = $1 AND ledger = $5 AND ledger_hash = $6",
            )
            .bind(network.as_str())
            .bind(i64::from(next.ledger))
            .bind(next.hash.as_slice())
            .bind(next.close_time)
            .bind(i64::from(p.ledger))
            .bind(p.hash.as_slice())
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        };
        if moved != 1 {
            tx.rollback().await?;
            return Err(StoreError::CursorConflict { network });
        }

        if !events.is_empty() {
            // Delivered on commit; wakes live streams.
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(NOTIFY_CHANNEL)
                .bind(network.as_str())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        self.remember_partitions(created);
        Ok(queued)
    }

    /// Caches partitions created by a committed transaction.
    pub(crate) fn remember_partitions(&self, created: Vec<u32>) {
        if !created.is_empty()
            && let Ok(mut known) = self.partitions.lock()
        {
            known.extend(created);
        }
    }

    /// Newest events first, for inspection from the CLI.
    pub async fn recent_events(
        &self,
        network: Network,
        contract: Option<&ContractAddress>,
        limit: u32,
    ) -> Result<Vec<StoredEvent>> {
        let q = EventQuery {
            contract: contract.cloned(),
            order: Order::Desc,
            limit,
            ..EventQuery::new(network)
        };
        self.query_events(&q).await
    }

    /// Every network's cursor.
    pub async fn cursors(&self) -> Result<Vec<(Network, Cursor)>> {
        let rows = sqlx::query(
            "SELECT network, ledger, ledger_hash, close_time FROM ingest_cursors ORDER BY network",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let n: String = r.try_get("network")?;
                let hash: Vec<u8> = r.try_get("ledger_hash")?;
                Ok((
                    parse_network(&n)?,
                    Cursor {
                        ledger: to_u32(r.try_get("ledger")?, "ledger")?,
                        hash: hash.try_into().map_err(|_| {
                            StoreError::Corrupt("ledger_hash is not 32 bytes".into())
                        })?,
                        close_time: r.try_get("close_time")?,
                    },
                ))
            })
            .collect()
    }

    /// Creates any missing partitions for the events' ledgers inside `tx`.
    /// Returns the partition starts it created, to cache after commit.
    pub(crate) async fn ensure_partitions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[NewEvent],
    ) -> Result<Vec<u32>> {
        let mut needed: Vec<u32> = events
            .iter()
            .map(|e| e.ledger / PARTITION_SIZE * PARTITION_SIZE)
            .collect();
        needed.sort_unstable();
        needed.dedup();
        if let Ok(known) = self.partitions.lock() {
            needed.retain(|s| !known.contains(s));
        }
        if needed.is_empty() {
            return Ok(needed);
        }
        // Serialize DDL across processes; IF NOT EXISTS alone races on catalog inserts.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('tide_events_partitions'))")
            .execute(&mut **tx)
            .await?;
        for start in &needed {
            let end = u64::from(*start) + u64::from(PARTITION_SIZE);
            // Values are integers we computed, never user input.
            let ddl = format!(
                "CREATE TABLE IF NOT EXISTS events_p{start:010} PARTITION OF events \
                 FOR VALUES FROM ({start}) TO ({end})"
            );
            sqlx::query(sqlx::AssertSqlSafe(ddl))
                .execute(&mut **tx)
                .await?;
        }
        Ok(needed)
    }
}

/// Inserts events, skipping ones already stored. Returns how many were new.
pub(crate) async fn insert_events(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    events: &[NewEvent],
) -> Result<u64> {
    if events.is_empty() {
        return Ok(0);
    }
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "INSERT INTO events (network, ledger, tx_index, event_index, op_index, stage, contract_id,
         tx_hash, tx_successful, close_time, event_type, name, topics, data, event_xdr,
         wasm_hash, decode_mode, fields, spec_event) ",
    );
    let mut bad = None;
    qb.push_values(events, |mut b, e| {
        let tx_index = i32::try_from(e.tx_index);
        let event_index = i32::try_from(e.event_index);
        let op_index = e.op_index.map(i32::try_from).transpose();
        let (Ok(tx_index), Ok(event_index), Ok(op_index)) = (tx_index, event_index, op_index)
        else {
            bad = Some(e.ledger);
            return;
        };
        b.push_bind(network.as_str())
            .push_bind(i64::from(e.ledger))
            .push_bind(tx_index)
            .push_bind(event_index)
            .push_bind(op_index)
            .push_bind(e.stage.as_str())
            .push_bind(e.contract_id.as_str().to_owned())
            .push_bind(e.tx_hash.to_vec())
            .push_bind(e.tx_successful)
            .push_bind(e.close_time)
            .push_bind(e.event_type)
            .push_bind(e.name.clone())
            .push_bind(e.topics.clone())
            .push_bind(e.data.clone())
            .push_bind(e.event_xdr.clone())
            .push_bind(e.wasm_hash.map(|h| h.to_vec()))
            .push_bind(e.decode_mode)
            .push_bind(e.fields.clone())
            .push_bind(e.spec_event.clone());
    });
    if let Some(ledger) = bad {
        return Err(StoreError::Corrupt(format!(
            "event index out of range in ledger {ledger}"
        )));
    }
    qb.push(" ON CONFLICT DO NOTHING");
    Ok(qb.build().execute(&mut **tx).await?.rows_affected())
}

pub(crate) fn stored_event(r: &sqlx::postgres::PgRow) -> Result<StoredEvent> {
    let network: String = r.try_get("network")?;
    let tx_hash: Vec<u8> = r.try_get("tx_hash")?;
    let op_index: Option<i32> = r.try_get("op_index")?;
    Ok(StoredEvent {
        network: parse_network(&network)?,
        ledger: to_u32(r.try_get::<i64, _>("ledger")?, "ledger")?,
        tx_index: to_u32(r.try_get::<i32, _>("tx_index")?.into(), "tx_index")?,
        event_index: to_u32(r.try_get::<i32, _>("event_index")?.into(), "event_index")?,
        op_index: op_index.map(|v| to_u32(v.into(), "op_index")).transpose()?,
        stage: r.try_get("stage")?,
        contract_id: r.try_get("contract_id")?,
        tx_hash: hex::encode(tx_hash),
        tx_successful: r.try_get("tx_successful")?,
        close_time: r.try_get("close_time")?,
        event_type: r.try_get("event_type")?,
        name: r.try_get("name")?,
        topics: r.try_get("topics")?,
        data: r.try_get("data")?,
        decode_mode: r.try_get("decode_mode")?,
        fields: r.try_get("fields")?,
        spec_event: r.try_get("spec_event")?,
        wasm_hash: r
            .try_get::<Option<Vec<u8>>, _>("wasm_hash")?
            .map(hex::encode),
        event_xdr: r.try_get("event_xdr")?,
    })
}

pub(crate) fn to_u32(v: i64, col: &str) -> Result<u32> {
    u32::try_from(v).map_err(|_| StoreError::Corrupt(format!("{col} out of range: {v}")))
}

pub(crate) fn parse_network(s: &str) -> Result<Network> {
    Network::from_str(s).map_err(|e| StoreError::Corrupt(e.to_string()))
}

pub(crate) fn parse_contract(s: &str) -> Result<ContractAddress> {
    ContractAddress::from_str(s).map_err(|e| StoreError::Corrupt(e.to_string()))
}
