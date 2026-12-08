//! Webhook subscriptions, the delivery outbox and the delivery log.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use tide_core::{ContractAddress, EventJson, EventPosition, FieldFilter, Network, TopicFilter};

use crate::tenants::{Metric, TENANT_CAN_RECEIVE, add_usage};
use crate::{
    EventQuery, INSERT_CHUNK, NewEvent, Order, Result, Store, StoreError, StoredEvent,
    parse_network, stored_event, to_u32,
};

/// An encrypted HMAC secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedSecret {
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionStatus {
    Active,
    Disabled,
}

impl SubscriptionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Disabled => "disabled",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Subscription {
    pub id: i64,
    pub tenant_id: i64,
    pub network: Network,
    pub contract: ContractAddress,
    pub url: String,
    pub topic_filters: Vec<TopicFilter>,
    pub field_filters: Vec<FieldFilter>,
    pub status: SubscriptionStatus,
    pub consecutive_failures: u32,
    pub disabled_reason: Option<String>,
    pub disabled_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Subscription {
    /// True if the event passes this subscription's topic and field filters.
    pub fn matches(&self, topics: &serde_json::Value, ev: EventJson<'_>) -> bool {
        matches(&self.topic_filters, &self.field_filters, topics, ev)
    }
}

fn matches(
    topic_filters: &[TopicFilter],
    field_filters: &[FieldFilter],
    topics: &serde_json::Value,
    ev: EventJson<'_>,
) -> bool {
    let t = topics.as_array().map(Vec::as_slice).unwrap_or_default();
    TopicFilter::any_matches(topic_filters, t) && FieldFilter::all_match(field_filters, ev)
}

pub struct NewSubscription {
    pub tenant_id: i64,
    pub network: Network,
    pub contract: ContractAddress,
    pub url: String,
    pub topic_filters: Vec<TopicFilter>,
    pub field_filters: Vec<FieldFilter>,
    pub secret: EncryptedSecret,
}

/// Changes to a subscription; `None` keeps the current value.
#[derive(Default)]
pub struct SubscriptionUpdate {
    pub url: Option<String>,
    pub topic_filters: Option<Vec<TopicFilter>>,
    pub field_filters: Option<Vec<FieldFilter>>,
    /// Re-enable: clears the failure count, reason and backoff.
    pub enable: bool,
    /// Disable with this reason. Ignored if `enable` is set.
    pub disable: Option<String>,
    pub secret: Option<EncryptedSecret>,
}

/// A subscription leased to one worker.
#[derive(Debug, Clone)]
pub struct Lease {
    pub subscription: Subscription,
    pub secret: EncryptedSecret,
}

/// A queued delivery. `event` is `None` if the event is no longer stored.
#[derive(Debug, Clone)]
pub struct OutboxItem {
    pub position: EventPosition,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub event: Option<StoredEvent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Delivered,
    /// Failed; retry the same event at `retry_at`.
    Retry {
        retry_at: DateTime<Utc>,
    },
    /// Failed for the last time; the event is dead-lettered and the queue moves on.
    Dead,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::Retry { .. } => "retry",
            Self::Dead => "dead",
        }
    }
}

/// One delivery attempt, as recorded by a worker.
pub struct AttemptRecord<'a> {
    pub position: EventPosition,
    /// 1-based attempt number for this event.
    pub attempt: u32,
    pub outcome: Outcome,
    pub status_code: Option<u16>,
    pub error: Option<&'a str>,
    pub duration: Duration,
    /// Disable the subscription with this reason.
    pub disable: Option<&'a str>,
}

/// A row of the delivery log.
#[derive(Debug, Clone, PartialEq)]
pub struct AttemptLog {
    pub id: i64,
    pub position: EventPosition,
    pub attempt: u32,
    pub attempted_at: DateTime<Utc>,
    pub outcome: String,
    pub status_code: Option<u16>,
    pub error: Option<String>,
    pub duration_ms: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueDepth {
    pub pending: i64,
    pub dead: i64,
}

#[derive(Debug, thiserror::Error)]
#[error("lease on subscription {0} was lost")]
pub struct LeaseLost(pub i64);

const SUB_COLUMNS: &str = "id, tenant_id, network, contract_id, url, topic_filters, field_filters, status, \
     consecutive_failures, disabled_reason, disabled_at, created_at, updated_at";

fn subscription(r: &PgRow) -> Result<Subscription> {
    let network: String = r.try_get("network")?;
    let contract: String = r.try_get("contract_id")?;
    let status: String = r.try_get("status")?;
    let corrupt =
        |what: &str, e: &dyn std::fmt::Display| StoreError::Corrupt(format!("{what}: {e}"));
    Ok(Subscription {
        id: r.try_get("id")?,
        tenant_id: r.try_get("tenant_id")?,
        network: parse_network(&network)?,
        contract: contract.parse().map_err(|e| corrupt("contract_id", &e))?,
        url: r.try_get("url")?,
        topic_filters: serde_json::from_value(r.try_get("topic_filters")?)
            .map_err(|e| corrupt("topic_filters", &e))?,
        field_filters: serde_json::from_value(r.try_get("field_filters")?)
            .map_err(|e| corrupt("field_filters", &e))?,
        status: match status.as_str() {
            "active" => SubscriptionStatus::Active,
            "disabled" => SubscriptionStatus::Disabled,
            other => return Err(corrupt("status", &other)),
        },
        consecutive_failures: to_u32(
            r.try_get::<i32, _>("consecutive_failures")?.into(),
            "consecutive_failures",
        )?,
        disabled_reason: r.try_get("disabled_reason")?,
        disabled_at: r.try_get("disabled_at")?,
        created_at: r.try_get("created_at")?,
        updated_at: r.try_get("updated_at")?,
    })
}

fn json<T: serde::Serialize>(v: &T) -> Result<serde_json::Value> {
    serde_json::to_value(v).map_err(|e| StoreError::Corrupt(format!("encode filters: {e}")))
}

fn pos_binds(p: EventPosition) -> (i64, i32, i32) {
    (
        i64::from(p.ledger),
        i32::try_from(p.tx_index).unwrap_or(i32::MAX),
        i32::try_from(p.event_index).unwrap_or(i32::MAX),
    )
}

fn position(r: &PgRow) -> Result<EventPosition> {
    Ok(EventPosition {
        ledger: to_u32(r.try_get("ledger")?, "ledger")?,
        tx_index: to_u32(r.try_get::<i32, _>("tx_index")?.into(), "tx_index")?,
        event_index: to_u32(r.try_get::<i32, _>("event_index")?.into(), "event_index")?,
    })
}

/// A subscription's id and filters, for matching at enqueue time.
type SubFilters = (i64, Vec<TopicFilter>, Vec<FieldFilter>);

/// Queues `events` for every active subscription they match, inside the page transaction.
/// Returns the number of deliveries queued.
pub(crate) async fn enqueue(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    events: &[NewEvent],
) -> Result<u64> {
    if events.is_empty() {
        return Ok(0);
    }
    let mut contracts: Vec<&str> = events.iter().map(|e| e.contract_id.as_str()).collect();
    contracts.sort_unstable();
    contracts.dedup();
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT s.id, s.contract_id, s.topic_filters, s.field_filters FROM webhook_subscriptions s
         JOIN tenants t ON t.id = s.tenant_id JOIN plans p ON p.id = t.plan_id
         WHERE s.network = $1 AND s.status = 'active' AND s.contract_id = ANY($2)
           AND {TENANT_CAN_RECEIVE}"
    )))
    .bind(network.as_str())
    .bind(&contracts)
    .fetch_all(&mut **tx)
    .await?;
    let mut by_contract: HashMap<String, Vec<SubFilters>> = HashMap::new();
    for r in &rows {
        let corrupt =
            |e: serde_json::Error| StoreError::Corrupt(format!("subscription filters: {e}"));
        by_contract
            .entry(r.try_get("contract_id")?)
            .or_default()
            .push((
                r.try_get("id")?,
                serde_json::from_value(r.try_get("topic_filters")?).map_err(corrupt)?,
                serde_json::from_value(r.try_get("field_filters")?).map_err(corrupt)?,
            ));
    }
    if by_contract.is_empty() {
        return Ok(0);
    }
    let mut out: Vec<(i64, EventPosition)> = Vec::new();
    for e in events {
        let Some(subs) = by_contract.get(e.contract_id.as_str()) else {
            continue;
        };
        let view = EventJson {
            topics: &e.topics,
            data: &e.data,
            fields: e.fields.as_ref(),
        };
        for (id, tf, ff) in subs {
            if matches(tf, ff, &e.topics, view) {
                out.push((
                    *id,
                    EventPosition {
                        ledger: e.ledger,
                        tx_index: e.tx_index,
                        event_index: e.event_index,
                    },
                ));
            }
        }
    }
    insert_outbox(tx, &out, false).await
}

/// Queues a contract's stored events in `from..=to` for its active subscriptions, skipping
/// ones already queued. Returns the number of deliveries queued.
pub(crate) async fn enqueue_stored(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    contract: &ContractAddress,
    from: u32,
    to: u32,
) -> Result<u64> {
    let mut q = EventQuery {
        contract: Some(contract.clone()),
        from_ledger: Some(from),
        to_ledger: Some(to),
        order: Order::Asc,
        limit: INSERT_CHUNK as u32,
        ..EventQuery::new(network)
    };
    let subs = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT s.id, s.topic_filters, s.field_filters FROM webhook_subscriptions s
         JOIN tenants t ON t.id = s.tenant_id JOIN plans p ON p.id = t.plan_id
         WHERE s.network = $1 AND s.contract_id = $2 AND s.status = 'active'
           AND {TENANT_CAN_RECEIVE}"
    )))
    .bind(network.as_str())
    .bind(contract.as_str())
    .fetch_all(&mut **tx)
    .await?;
    let corrupt = |e: serde_json::Error| StoreError::Corrupt(format!("subscription filters: {e}"));
    let subs: Vec<SubFilters> = subs
        .iter()
        .map(|r| {
            Ok((
                r.try_get("id")?,
                serde_json::from_value(r.try_get("topic_filters")?).map_err(corrupt)?,
                serde_json::from_value(r.try_get("field_filters")?).map_err(corrupt)?,
            ))
        })
        .collect::<Result<_>>()?;
    if subs.is_empty() {
        return Ok(0);
    }
    let mut n = 0;
    loop {
        let events = crate::events::query_events_in(&mut **tx, &q).await?;
        let Some(last) = events.last() else { break };
        q.after = Some(last.position());
        let mut rows = Vec::new();
        for e in &events {
            let view = EventJson {
                topics: &e.topics,
                data: &e.data,
                fields: e.fields.as_ref(),
            };
            for (id, tf, ff) in &subs {
                if matches(tf, ff, &e.topics, view) {
                    rows.push((*id, e.position()));
                }
            }
        }
        n += insert_outbox(tx, &rows, false).await?;
    }
    Ok(n)
}

/// Inserts outbox rows. With `reset`, existing rows go back to pending.
async fn insert_outbox(
    tx: &mut Transaction<'_, Postgres>,
    rows: &[(i64, EventPosition)],
    reset: bool,
) -> Result<u64> {
    let mut n = 0;
    for chunk in rows.chunks(INSERT_CHUNK) {
        let (mut ids, mut ledgers, mut txs, mut evs) = (vec![], vec![], vec![], vec![]);
        for (id, p) in chunk {
            let (l, t, e) = pos_binds(*p);
            ids.push(*id);
            ledgers.push(l);
            txs.push(t);
            evs.push(e);
        }
        let conflict = if reset {
            "ON CONFLICT (subscription_id, ledger, tx_index, event_index) DO UPDATE
             SET status = 'pending', attempts = 0, last_error = NULL, updated_at = now()"
        } else {
            "ON CONFLICT DO NOTHING"
        };
        n += sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO webhook_outbox (subscription_id, ledger, tx_index, event_index)
             SELECT * FROM UNNEST($1::bigint[], $2::bigint[], $3::int[], $4::int[]) {conflict}"
        )))
        .bind(&ids)
        .bind(&ledgers)
        .bind(&txs)
        .bind(&evs)
        .execute(&mut **tx)
        .await?
        .rows_affected();
    }
    Ok(n)
}

impl Store {
    pub async fn create_subscription(&self, s: &NewSubscription) -> Result<Subscription> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO webhook_subscriptions
                (network, contract_id, url, secret_ciphertext, secret_nonce, topic_filters,
                 field_filters, tenant_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING {SUB_COLUMNS}"
        )))
        .bind(s.network.as_str())
        .bind(s.contract.as_str())
        .bind(&s.url)
        .bind(&s.secret.ciphertext)
        .bind(&s.secret.nonce)
        .bind(json(&s.topic_filters)?)
        .bind(json(&s.field_filters)?)
        .bind(s.tenant_id)
        .fetch_one(self.pool())
        .await?;
        subscription(&r)
    }

    /// A tenant's subscriptions (every tenant's when `None`).
    pub async fn subscriptions(
        &self,
        tenant_id: Option<i64>,
        network: Option<Network>,
    ) -> Result<Vec<Subscription>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SUB_COLUMNS} FROM webhook_subscriptions
             WHERE ($1::text IS NULL OR network = $1) AND ($2::bigint IS NULL OR tenant_id = $2)
             ORDER BY id"
        )))
        .bind(network.map(Network::as_str))
        .bind(tenant_id)
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(subscription).collect()
    }

    pub async fn subscription(&self, id: i64) -> Result<Option<Subscription>> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SUB_COLUMNS} FROM webhook_subscriptions WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(subscription).transpose()
    }

    pub async fn update_subscription(
        &self,
        id: i64,
        u: &SubscriptionUpdate,
    ) -> Result<Option<Subscription>> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE webhook_subscriptions SET
                url = COALESCE($2, url),
                topic_filters = COALESCE($3, topic_filters),
                field_filters = COALESCE($4, field_filters),
                secret_ciphertext = COALESCE($5, secret_ciphertext),
                secret_nonce = COALESCE($6, secret_nonce),
                status = CASE WHEN $7 THEN 'active' WHEN $8::text IS NOT NULL THEN 'disabled'
                         ELSE status END,
                consecutive_failures = CASE WHEN $7 THEN 0 ELSE consecutive_failures END,
                disabled_reason = CASE WHEN $7 THEN NULL ELSE COALESCE($8, disabled_reason) END,
                disabled_at = CASE WHEN $7 THEN NULL WHEN $8::text IS NOT NULL THEN now()
                              ELSE disabled_at END,
                retry_at = CASE WHEN $7 THEN NULL ELSE retry_at END,
                updated_at = now()
             WHERE id = $1 RETURNING {SUB_COLUMNS}"
        )))
        .bind(id)
        .bind(u.url.as_deref())
        .bind(u.topic_filters.as_ref().map(json).transpose()?)
        .bind(u.field_filters.as_ref().map(json).transpose()?)
        .bind(u.secret.as_ref().map(|s| s.ciphertext.as_slice()))
        .bind(u.secret.as_ref().map(|s| s.nonce.as_slice()))
        .bind(u.enable)
        .bind(if u.enable { None } else { u.disable.as_deref() })
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(subscription).transpose()
    }

    /// Deletes a subscription with its queue and delivery log.
    pub async fn delete_subscription(&self, id: i64) -> Result<bool> {
        let r = sqlx::query("DELETE FROM webhook_subscriptions WHERE id = $1")
            .bind(id)
            .execute(self.pool())
            .await?;
        Ok(r.rows_affected() == 1)
    }

    /// Leases up to `limit` active subscriptions that have deliveries due.
    pub async fn claim_subscriptions(
        &self,
        owner: &str,
        lease: Duration,
        limit: u32,
    ) -> Result<Vec<Lease>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE webhook_subscriptions SET lease_owner = $1,
                lease_until = now() + make_interval(secs => $2)
             WHERE id IN (
                SELECT s.id FROM webhook_subscriptions s
                WHERE s.status = 'active'
                  AND EXISTS (SELECT 1 FROM tenants t WHERE t.id = s.tenant_id AND t.status = 'active')
                  AND (s.lease_until IS NULL OR s.lease_until < now())
                  AND (s.retry_at IS NULL OR s.retry_at <= now())
                  AND EXISTS (SELECT 1 FROM webhook_outbox o
                              WHERE o.subscription_id = s.id AND o.status = 'pending')
                ORDER BY s.retry_at NULLS FIRST, s.id
                LIMIT $3 FOR UPDATE SKIP LOCKED)
             RETURNING {SUB_COLUMNS}, secret_ciphertext, secret_nonce"
        )))
        .bind(owner)
        .bind(lease.as_secs_f64())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                Ok(Lease {
                    subscription: subscription(r)?,
                    secret: EncryptedSecret {
                        ciphertext: r.try_get("secret_ciphertext")?,
                        nonce: r.try_get("secret_nonce")?,
                    },
                })
            })
            .collect()
    }

    /// Extends a lease. Returns false if it was lost.
    pub async fn renew_lease(&self, id: i64, owner: &str, lease: Duration) -> Result<bool> {
        let r = sqlx::query(
            "UPDATE webhook_subscriptions SET lease_until = now() + make_interval(secs => $3)
             WHERE id = $1 AND lease_owner = $2 AND status = 'active'",
        )
        .bind(id)
        .bind(owner)
        .bind(lease.as_secs_f64())
        .execute(self.pool())
        .await?;
        Ok(r.rows_affected() == 1)
    }

    /// Gives up a lease.
    pub async fn release_lease(&self, id: i64, owner: &str) -> Result<()> {
        sqlx::query(
            "UPDATE webhook_subscriptions SET lease_owner = NULL, lease_until = NULL
             WHERE id = $1 AND lease_owner = $2",
        )
        .bind(id)
        .bind(owner)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// The next pending deliveries for a subscription, oldest event first.
    pub async fn pending_deliveries(&self, id: i64, limit: u32) -> Result<Vec<OutboxItem>> {
        self.outbox_items(id, "pending", None, limit).await
    }

    /// Dead letters, oldest event first, after `after` if given.
    pub async fn dead_letters(
        &self,
        id: i64,
        after: Option<EventPosition>,
        limit: u32,
    ) -> Result<Vec<OutboxItem>> {
        self.outbox_items(id, "dead", after, limit).await
    }

    async fn outbox_items(
        &self,
        id: i64,
        status: &'static str,
        after: Option<EventPosition>,
        limit: u32,
    ) -> Result<Vec<OutboxItem>> {
        let (l, t, e) = after.map(pos_binds).unwrap_or((-1, -1, -1));
        let rows = sqlx::query(
            "SELECT o.ledger, o.tx_index, o.event_index, o.attempts, o.last_error,
                    o.updated_at AS outbox_updated_at, e.network AS event_network,
                    e.network, e.op_index, e.stage, e.contract_id, e.tx_hash, e.tx_successful,
                    e.close_time, e.event_type, e.name, e.topics, e.data, e.decode_mode,
                    e.fields, e.spec_event, e.wasm_hash, NULL::bytea AS event_xdr
             FROM webhook_outbox o
             JOIN webhook_subscriptions s ON s.id = o.subscription_id
             LEFT JOIN events e ON e.network = s.network AND e.ledger = o.ledger
                  AND e.tx_index = o.tx_index AND e.event_index = o.event_index
             WHERE o.subscription_id = $1 AND o.status = $2
               AND (o.ledger, o.tx_index, o.event_index) > ($3, $4, $5)
             ORDER BY o.ledger, o.tx_index, o.event_index
             LIMIT $6",
        )
        .bind(id)
        .bind(status)
        .bind(l)
        .bind(t)
        .bind(e)
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                let has_event = r.try_get::<Option<String>, _>("event_network")?.is_some();
                Ok(OutboxItem {
                    position: position(r)?,
                    attempts: to_u32(r.try_get::<i32, _>("attempts")?.into(), "attempts")?,
                    last_error: r.try_get("last_error")?,
                    updated_at: r.try_get("outbox_updated_at")?,
                    event: if has_event {
                        Some(stored_event(r)?)
                    } else {
                        None
                    },
                })
            })
            .collect()
    }

    /// Records an attempt, updates the queue and the subscription's failure state in one
    /// transaction. Returns `Ok(Err(LeaseLost))`, changing nothing, if this worker no
    /// longer holds the lease.
    pub async fn record_attempt(
        &self,
        id: i64,
        owner: &str,
        a: &AttemptRecord<'_>,
    ) -> Result<std::result::Result<(), LeaseLost>> {
        let mut tx = self.pool().begin().await?;
        let delivered = a.outcome == Outcome::Delivered;
        let retry_at = match a.outcome {
            Outcome::Retry { retry_at } => Some(retry_at),
            _ => None,
        };
        let held = sqlx::query(
            "UPDATE webhook_subscriptions SET
                consecutive_failures = CASE WHEN $3 THEN 0 ELSE consecutive_failures + 1 END,
                retry_at = $4,
                status = CASE WHEN $5::text IS NULL THEN status ELSE 'disabled' END,
                disabled_reason = COALESCE($5, disabled_reason),
                disabled_at = CASE WHEN $5::text IS NULL THEN disabled_at ELSE now() END,
                lease_owner = CASE WHEN $5::text IS NULL THEN lease_owner ELSE NULL END,
                lease_until = CASE WHEN $5::text IS NULL THEN lease_until ELSE NULL END,
                updated_at = now()
             WHERE id = $1 AND lease_owner = $2 RETURNING tenant_id",
        )
        .bind(id)
        .bind(owner)
        .bind(delivered)
        .bind(retry_at)
        .bind(a.disable)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(tenant) = held else {
            tx.rollback().await?;
            return Ok(Err(LeaseLost(id)));
        };
        if delivered {
            let tenant: i64 = tenant.try_get("tenant_id")?;
            add_usage(&mut tx, tenant, Metric::WebhookDeliveries, 1).await?;
        }
        let (l, t, e) = pos_binds(a.position);
        let status = match a.outcome {
            Outcome::Delivered => "delivered",
            Outcome::Retry { .. } => "pending",
            Outcome::Dead => "dead",
        };
        sqlx::query(
            "UPDATE webhook_outbox SET status = $5, attempts = $6, last_error = $7, updated_at = now()
             WHERE subscription_id = $1 AND ledger = $2 AND tx_index = $3 AND event_index = $4",
        )
        .bind(id)
        .bind(l)
        .bind(t)
        .bind(e)
        .bind(status)
        .bind(i32::try_from(a.attempt).unwrap_or(i32::MAX))
        .bind(a.error)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO webhook_attempts (subscription_id, ledger, tx_index, event_index, attempt,
                 outcome, status_code, error, duration_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(id)
        .bind(l)
        .bind(t)
        .bind(e)
        .bind(i32::try_from(a.attempt).unwrap_or(i32::MAX))
        .bind(a.outcome.as_str())
        .bind(a.status_code.map(i32::from))
        .bind(a.error)
        .bind(i32::try_from(a.duration.as_millis()).unwrap_or(i32::MAX))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Ok(()))
    }

    /// The delivery log, newest first, before attempt id `before` if given.
    pub async fn delivery_log(
        &self,
        id: i64,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<AttemptLog>> {
        let rows = sqlx::query(
            "SELECT id, ledger, tx_index, event_index, attempt, attempted_at, outcome,
                    status_code, error, duration_ms
             FROM webhook_attempts
             WHERE subscription_id = $1 AND ($2::bigint IS NULL OR id < $2)
             ORDER BY id DESC LIMIT $3",
        )
        .bind(id)
        .bind(before)
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                let code: Option<i32> = r.try_get("status_code")?;
                Ok(AttemptLog {
                    id: r.try_get("id")?,
                    position: position(r)?,
                    attempt: to_u32(r.try_get::<i32, _>("attempt")?.into(), "attempt")?,
                    attempted_at: r.try_get("attempted_at")?,
                    outcome: r.try_get("outcome")?,
                    status_code: code.and_then(|c| u16::try_from(c).ok()),
                    error: r.try_get("error")?,
                    duration_ms: to_u32(r.try_get::<i32, _>("duration_ms")?.into(), "duration_ms")?,
                })
            })
            .collect()
    }

    /// Puts dead letters back in the queue. Returns how many.
    pub async fn replay_dead_letters(&self, id: i64) -> Result<u64> {
        let mut tx = self.pool().begin().await?;
        let n = sqlx::query(
            "UPDATE webhook_outbox SET status = 'pending', attempts = 0, last_error = NULL,
                updated_at = now()
             WHERE subscription_id = $1 AND status = 'dead'",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        clear_backoff(&mut tx, id).await?;
        tx.commit().await?;
        Ok(n)
    }

    /// Queues every stored event in `from..=to` that matches the subscription's current
    /// filters, including ones already delivered. Returns how many were queued.
    pub async fn replay_range(&self, id: i64, from: u32, to: u32) -> Result<u64> {
        let Some(sub) = self.subscription(id).await? else {
            return Ok(0);
        };
        let mut q = EventQuery {
            contract: Some(sub.contract.clone()),
            from_ledger: Some(from),
            to_ledger: Some(to),
            order: Order::Asc,
            limit: INSERT_CHUNK as u32,
            ..EventQuery::new(sub.network)
        };
        let mut n = 0;
        loop {
            let events = self.query_events(&q).await?;
            let Some(last) = events.last() else { break };
            q.after = Some(last.position());
            let rows: Vec<(i64, EventPosition)> = events
                .iter()
                .filter(|e| {
                    let view = EventJson {
                        topics: &e.topics,
                        data: &e.data,
                        fields: e.fields.as_ref(),
                    };
                    sub.matches(&e.topics, view)
                })
                .map(|e| (id, e.position()))
                .collect();
            let mut tx = self.pool().begin().await?;
            n += insert_outbox(&mut tx, &rows, true).await?;
            clear_backoff(&mut tx, id).await?;
            tx.commit().await?;
        }
        Ok(n)
    }

    /// Pending and dead-lettered deliveries across all subscriptions.
    pub async fn queue_depth(&self) -> Result<QueueDepth> {
        let rows = sqlx::query(
            "SELECT status, count(*) AS n FROM webhook_outbox
             WHERE status IN ('pending', 'dead') GROUP BY status",
        )
        .fetch_all(self.pool())
        .await?;
        let mut d = QueueDepth::default();
        for r in rows {
            let status: String = r.try_get("status")?;
            let n: i64 = r.try_get("n")?;
            match status.as_str() {
                "pending" => d.pending = n,
                _ => d.dead = n,
            }
        }
        Ok(d)
    }

    /// Deletes delivered outbox rows and delivery log entries older than `age`.
    pub async fn prune_deliveries(&self, age: Duration) -> Result<(u64, u64)> {
        let secs = age.as_secs_f64();
        let outbox = sqlx::query(
            "DELETE FROM webhook_outbox
             WHERE status = 'delivered' AND updated_at < now() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(self.pool())
        .await?
        .rows_affected();
        let log = sqlx::query(
            "DELETE FROM webhook_attempts WHERE attempted_at < now() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(self.pool())
        .await?
        .rows_affected();
        Ok((outbox, log))
    }
}

/// Replayed rows should go out now, not after the head-of-line backoff.
async fn clear_backoff(tx: &mut Transaction<'_, Postgres>, id: i64) -> Result<()> {
    sqlx::query("UPDATE webhook_subscriptions SET retry_at = NULL WHERE id = $1")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
