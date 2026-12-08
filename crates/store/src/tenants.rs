//! Tenants, plans, API keys, per-tenant registrations, usage metering and retention.

use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rand::RngCore;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use tide_core::{ContractAddress, Network, TopicFilter};

use crate::{
    NewEvent, Result, Store, StoreError, WatchedContract, parse_contract, parse_network, to_u32,
};

/// The tenant of a self-hosted (single-tenant) deployment.
pub const DEFAULT_TENANT: i64 = 1;

/// Metrics counted against the monthly event quota.
pub const EVENT_METRICS: [&str; 2] = ["events_indexed", "events_backfilled"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    /// Live events matching one of the tenant's registrations.
    EventsIndexed,
    /// Events found by the tenant's backfill jobs.
    EventsBackfilled,
    /// Successful webhook deliveries.
    WebhookDeliveries,
    ApiRequests,
}

impl Metric {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EventsIndexed => "events_indexed",
            Self::EventsBackfilled => "events_backfilled",
            Self::WebhookDeliveries => "webhook_deliveries",
            Self::ApiRequests => "api_requests",
        }
    }
}

/// Quotas and limits; `None` means unlimited.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Plan {
    pub id: String,
    pub max_contracts: Option<u32>,
    pub max_webhooks: Option<u32>,
    pub max_events_per_month: Option<u64>,
    pub rate_limit_per_sec: Option<u32>,
    pub rate_limit_burst: Option<u32>,
    pub retention_days: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantStatus {
    Active,
    Suspended,
}

impl TenantStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Suspended => "suspended",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Tenant {
    pub id: i64,
    pub name: String,
    pub plan: Plan,
    /// Overrides the plan's retention.
    pub retention_override: Option<u32>,
    pub status: TenantStatus,
    pub created_at: DateTime<Utc>,
}

impl Tenant {
    /// Days of events this tenant can see; `None` means all.
    pub fn retention_days(&self) -> Option<u32> {
        self.retention_override.or(self.plan.retention_days)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApiKey {
    pub id: i64,
    pub tenant_id: i64,
    pub prefix: String,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

/// Changes to a tenant; `None` keeps the current value.
#[derive(Debug, Default)]
pub struct TenantUpdate<'a> {
    pub plan: Option<&'a str>,
    /// `Some(None)` clears the override.
    pub retention_days: Option<Option<u32>>,
    pub status: Option<TenantStatus>,
}

/// First day of the month containing `t`.
pub fn period_of(t: DateTime<Utc>) -> NaiveDate {
    NaiveDate::from_ymd_opt(t.year(), t.month(), 1).unwrap_or_default()
}

const PLAN_COLUMNS: &str = "p.id AS plan_id, p.max_contracts, p.max_webhooks, \
     p.max_events_per_month, p.rate_limit_per_sec, p.rate_limit_burst, \
     p.retention_days AS plan_retention_days";
const TENANT_SELECT: &str = "SELECT t.id, t.name, t.retention_days, t.status, t.created_at, \
     p.id AS plan_id, p.max_contracts, p.max_webhooks, p.max_events_per_month, \
     p.rate_limit_per_sec, p.rate_limit_burst, p.retention_days AS plan_retention_days \
     FROM tenants t JOIN plans p ON p.id = t.plan_id";

fn opt_u32(r: &PgRow, c: &str) -> Result<Option<u32>> {
    r.try_get::<Option<i32>, _>(c)?
        .map(|v| to_u32(v.into(), c))
        .transpose()
}

fn plan(r: &PgRow) -> Result<Plan> {
    Ok(Plan {
        id: r.try_get("plan_id")?,
        max_contracts: opt_u32(r, "max_contracts")?,
        max_webhooks: opt_u32(r, "max_webhooks")?,
        max_events_per_month: r
            .try_get::<Option<i64>, _>("max_events_per_month")?
            .map(|v| v.max(0) as u64),
        rate_limit_per_sec: opt_u32(r, "rate_limit_per_sec")?,
        rate_limit_burst: opt_u32(r, "rate_limit_burst")?,
        retention_days: opt_u32(r, "plan_retention_days")?,
    })
}

fn tenant(r: &PgRow) -> Result<Tenant> {
    let status: String = r.try_get("status")?;
    Ok(Tenant {
        id: r.try_get("id")?,
        name: r.try_get("name")?,
        plan: plan(r)?,
        retention_override: opt_u32(r, "retention_days")?,
        status: match status.as_str() {
            "active" => TenantStatus::Active,
            "suspended" => TenantStatus::Suspended,
            other => return Err(StoreError::Corrupt(format!("tenant status {other}"))),
        },
        created_at: r.try_get("created_at")?,
    })
}

fn api_key(r: &PgRow) -> Result<ApiKey> {
    Ok(ApiKey {
        id: r.try_get("id")?,
        tenant_id: r.try_get("tenant_id")?,
        prefix: r.try_get("prefix")?,
        name: r.try_get("name")?,
        created_at: r.try_get("created_at")?,
        last_used_at: r.try_get("last_used_at")?,
        revoked_at: r.try_get("revoked_at")?,
    })
}

fn i32_opt(v: Option<u32>) -> Option<i32> {
    v.map(|v| i32::try_from(v).unwrap_or(i32::MAX))
}

/// Splits `tide_<prefix>_<secret>` and returns the prefix.
fn key_prefix(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("tide_")?;
    let (prefix, secret) = rest.split_once('_')?;
    (prefix.len() == 12 && !secret.is_empty()).then_some(prefix)
}

/// Filters indexing the union of the given registrations: empty if any is unfiltered.
fn union_filters(all: Vec<Vec<TopicFilter>>) -> Vec<TopicFilter> {
    if all.iter().any(Vec::is_empty) {
        return Vec::new();
    }
    let mut out: Vec<TopicFilter> = Vec::new();
    for f in all.into_iter().flatten() {
        if !out.contains(&f) {
            out.push(f);
        }
    }
    out
}

fn filters_from(v: serde_json::Value) -> Result<Vec<TopicFilter>> {
    serde_json::from_value(v).map_err(|e| StoreError::Corrupt(format!("topic_filters: {e}")))
}

/// Recomputes a contract's indexing filters from its tenants; deletes it if none is left.
async fn sync_contract(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    contract: &ContractAddress,
) -> Result<()> {
    let rows: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT topic_filters FROM tenant_contracts WHERE network = $1 AND contract_id = $2",
    )
    .bind(network.as_str())
    .bind(contract.as_str())
    .fetch_all(&mut **tx)
    .await?;
    if rows.is_empty() {
        sqlx::query("DELETE FROM contracts WHERE network = $1 AND contract_id = $2")
            .bind(network.as_str())
            .bind(contract.as_str())
            .execute(&mut **tx)
            .await?;
        return Ok(());
    }
    let all = rows
        .into_iter()
        .map(filters_from)
        .collect::<Result<Vec<_>>>()?;
    let union = serde_json::to_value(union_filters(all))
        .map_err(|e| StoreError::Corrupt(format!("encode topic filters: {e}")))?;
    sqlx::query(
        "INSERT INTO contracts (network, contract_id, topic_filters) VALUES ($1, $2, $3)
         ON CONFLICT (network, contract_id)
         DO UPDATE SET topic_filters = EXCLUDED.topic_filters, updated_at = now()",
    )
    .bind(network.as_str())
    .bind(contract.as_str())
    .bind(union)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Adds to a tenant's usage for the current month.
pub(crate) async fn add_usage(
    tx: &mut Transaction<'_, Postgres>,
    tenant: i64,
    metric: Metric,
    n: u64,
) -> Result<()> {
    if n == 0 {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO usage_counters (tenant_id, period, metric, count) VALUES ($1, $2, $3, $4)
         ON CONFLICT (tenant_id, period, metric)
         DO UPDATE SET count = usage_counters.count + EXCLUDED.count, updated_at = now()",
    )
    .bind(tenant)
    .bind(period_of(Utc::now()))
    .bind(metric.as_str())
    .bind(i64::try_from(n).unwrap_or(i64::MAX))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Meters a page of live events: each tenant is charged for the events matching one of
/// its registrations of the event's contract.
pub(crate) async fn meter_events(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    events: &[NewEvent],
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let mut contracts: Vec<&str> = events.iter().map(|e| e.contract_id.as_str()).collect();
    contracts.sort_unstable();
    contracts.dedup();
    let rows = sqlx::query(
        "SELECT tenant_id, contract_id, topic_filters FROM tenant_contracts
         WHERE network = $1 AND contract_id = ANY($2)",
    )
    .bind(network.as_str())
    .bind(&contracts)
    .fetch_all(&mut **tx)
    .await?;
    let mut regs: HashMap<String, Vec<(i64, Vec<TopicFilter>)>> = HashMap::new();
    for r in &rows {
        regs.entry(r.try_get("contract_id")?).or_default().push((
            r.try_get("tenant_id")?,
            filters_from(r.try_get("topic_filters")?)?,
        ));
    }
    let mut counts: HashMap<i64, u64> = HashMap::new();
    for e in events {
        let topics = e.topics.as_array().map(Vec::as_slice).unwrap_or_default();
        for (tenant, filters) in regs.get(e.contract_id.as_str()).into_iter().flatten() {
            if filters.is_empty() || TopicFilter::any_matches(filters, topics) {
                *counts.entry(*tenant).or_default() += 1;
            }
        }
    }
    let mut counts: Vec<_> = counts.into_iter().collect();
    counts.sort_unstable();
    for (tenant, n) in counts {
        add_usage(tx, tenant, Metric::EventsIndexed, n).await?;
    }
    Ok(())
}

/// SQL condition, on tenant alias `t` and plan alias `p`: active and under its monthly
/// event quota.
pub(crate) const TENANT_CAN_RECEIVE: &str = "t.status = 'active' AND (p.max_events_per_month IS NULL \
     OR COALESCE((SELECT sum(u.count) FROM usage_counters u WHERE u.tenant_id = t.id \
        AND u.period = date_trunc('month', now() AT TIME ZONE 'UTC')::date \
        AND u.metric IN ('events_indexed', 'events_backfilled')), 0) < p.max_events_per_month)";

impl Store {
    pub async fn upsert_plan(&self, p: &Plan) -> Result<()> {
        sqlx::query(
            "INSERT INTO plans (id, max_contracts, max_webhooks, max_events_per_month,
                rate_limit_per_sec, rate_limit_burst, retention_days)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (id) DO UPDATE SET max_contracts = EXCLUDED.max_contracts,
                max_webhooks = EXCLUDED.max_webhooks,
                max_events_per_month = EXCLUDED.max_events_per_month,
                rate_limit_per_sec = EXCLUDED.rate_limit_per_sec,
                rate_limit_burst = EXCLUDED.rate_limit_burst,
                retention_days = EXCLUDED.retention_days, updated_at = now()",
        )
        .bind(&p.id)
        .bind(i32_opt(p.max_contracts))
        .bind(i32_opt(p.max_webhooks))
        .bind(
            p.max_events_per_month
                .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        )
        .bind(i32_opt(p.rate_limit_per_sec))
        .bind(i32_opt(p.rate_limit_burst))
        .bind(i32_opt(p.retention_days))
        .execute(self.pool())
        .await?;
        Ok(())
    }

    pub async fn plans(&self) -> Result<Vec<Plan>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {PLAN_COLUMNS} FROM plans p ORDER BY p.id"
        )))
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(plan).collect()
    }

    pub async fn create_tenant(
        &self,
        name: &str,
        plan: &str,
        retention_days: Option<u32>,
    ) -> Result<Tenant> {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO tenants (name, plan_id, retention_days) VALUES ($1, $2, $3) RETURNING id",
        )
        .bind(name)
        .bind(plan)
        .bind(i32_opt(retention_days))
        .fetch_one(self.pool())
        .await?;
        self.tenant(id)
            .await?
            .ok_or_else(|| StoreError::Corrupt("tenant vanished".into()))
    }

    pub async fn tenant(&self, id: i64) -> Result<Option<Tenant>> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{TENANT_SELECT} WHERE t.id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(tenant).transpose()
    }

    pub async fn tenant_by_name(&self, name: &str) -> Result<Option<Tenant>> {
        let r = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{TENANT_SELECT} WHERE t.name = $1"
        )))
        .bind(name)
        .fetch_optional(self.pool())
        .await?;
        r.as_ref().map(tenant).transpose()
    }

    pub async fn tenants(&self) -> Result<Vec<Tenant>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{TENANT_SELECT} ORDER BY t.id"
        )))
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(tenant).collect()
    }

    pub async fn update_tenant(&self, id: i64, u: &TenantUpdate<'_>) -> Result<Option<Tenant>> {
        sqlx::query(
            "UPDATE tenants SET plan_id = COALESCE($2, plan_id),
                retention_days = CASE WHEN $3 THEN $4 ELSE retention_days END,
                status = COALESCE($5, status), updated_at = now()
             WHERE id = $1",
        )
        .bind(id)
        .bind(u.plan)
        .bind(u.retention_days.is_some())
        .bind(i32_opt(u.retention_days.flatten()))
        .bind(u.status.map(TenantStatus::as_str))
        .execute(self.pool())
        .await?;
        self.tenant(id).await
    }

    /// Issues a key. The plaintext is returned once; only its hash is stored.
    pub async fn create_api_key(&self, tenant_id: i64, name: &str) -> Result<(ApiKey, String)> {
        let mut raw = [0u8; 41];
        rand::rng().fill_bytes(&mut raw);
        let prefix: String = hex::encode(&raw[..6]);
        let key = format!("tide_{prefix}_{}", URL_SAFE_NO_PAD.encode(&raw[9..]));
        let hash: [u8; 32] = Sha256::digest(key.as_bytes()).into();
        let r = sqlx::query(
            "INSERT INTO api_keys (tenant_id, prefix, key_hash, name) VALUES ($1, $2, $3, $4)
             RETURNING id, tenant_id, prefix, name, created_at, last_used_at, revoked_at",
        )
        .bind(tenant_id)
        .bind(&prefix)
        .bind(hash.as_slice())
        .bind(name)
        .fetch_one(self.pool())
        .await?;
        Ok((api_key(&r)?, key))
    }

    pub async fn api_keys(&self, tenant_id: i64) -> Result<Vec<ApiKey>> {
        let rows = sqlx::query(
            "SELECT id, tenant_id, prefix, name, created_at, last_used_at, revoked_at
             FROM api_keys WHERE tenant_id = $1 ORDER BY id",
        )
        .bind(tenant_id)
        .fetch_all(self.pool())
        .await?;
        rows.iter().map(api_key).collect()
    }

    /// Revokes a key, if `tenant_id` owns it (any tenant when `None`).
    pub async fn revoke_api_key(&self, id: i64, tenant_id: Option<i64>) -> Result<bool> {
        let r = sqlx::query(
            "UPDATE api_keys SET revoked_at = now()
             WHERE id = $1 AND revoked_at IS NULL AND ($2::bigint IS NULL OR tenant_id = $2)",
        )
        .bind(id)
        .bind(tenant_id)
        .execute(self.pool())
        .await?;
        Ok(r.rows_affected() == 1)
    }

    /// The key's id and tenant, if the key is valid and not revoked.
    pub async fn authenticate(&self, key: &str) -> Result<Option<(i64, Tenant)>> {
        let Some(prefix) = key_prefix(key) else {
            return Ok(None);
        };
        let r = sqlx::query(
            "SELECT id, tenant_id, key_hash FROM api_keys WHERE prefix = $1 AND revoked_at IS NULL",
        )
        .bind(prefix)
        .fetch_optional(self.pool())
        .await?;
        let Some(r) = r else { return Ok(None) };
        let stored: Vec<u8> = r.try_get("key_hash")?;
        let given: [u8; 32] = Sha256::digest(key.as_bytes()).into();
        // Digests, not keys, are compared, so timing reveals nothing about the key.
        if stored != given {
            return Ok(None);
        }
        let Some(t) = self.tenant(r.try_get("tenant_id")?).await? else {
            return Ok(None);
        };
        Ok(Some((r.try_get("id")?, t)))
    }

    /// Records that keys were used.
    pub async fn touch_api_keys(&self, ids: &[i64]) -> Result<()> {
        sqlx::query("UPDATE api_keys SET last_used_at = now() WHERE id = ANY($1)")
            .bind(ids)
            .execute(self.pool())
            .await?;
        Ok(())
    }

    /// Adds to tenants' usage for the current month.
    pub async fn record_usage(&self, counts: &[(i64, Metric, u64)]) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        for (tenant, metric, n) in counts {
            add_usage(&mut tx, *tenant, *metric, *n).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Usage by month and metric in `from..=to` (first days of months), oldest first.
    pub async fn usage(
        &self,
        tenant_id: i64,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<(NaiveDate, String, u64)>> {
        let rows = sqlx::query(
            "SELECT period, metric, count FROM usage_counters
             WHERE tenant_id = $1 AND period BETWEEN $2 AND $3 ORDER BY period, metric",
        )
        .bind(tenant_id)
        .bind(from)
        .bind(to)
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                let n: i64 = r.try_get("count")?;
                Ok((r.try_get("period")?, r.try_get("metric")?, n.max(0) as u64))
            })
            .collect()
    }

    /// Events counted against the monthly quota so far this month.
    pub async fn events_this_month(&self, tenant_id: i64) -> Result<u64> {
        let n: Option<i64> = sqlx::query_scalar(
            "SELECT sum(count)::bigint FROM usage_counters
             WHERE tenant_id = $1 AND period = $2 AND metric = ANY($3)",
        )
        .bind(tenant_id)
        .bind(period_of(Utc::now()))
        .bind(EVENT_METRICS.as_slice())
        .fetch_one(self.pool())
        .await?;
        Ok(n.unwrap_or(0).max(0) as u64)
    }

    /// Registers a contract for a tenant, or replaces its topic filters there.
    /// Returns true if newly registered for this tenant.
    pub async fn register_contract(
        &self,
        tenant_id: i64,
        network: Network,
        contract: &ContractAddress,
        filters: &[TopicFilter],
    ) -> Result<bool> {
        let filters = serde_json::to_value(filters)
            .map_err(|e| StoreError::Corrupt(format!("encode topic filters: {e}")))?;
        let mut tx = self.pool().begin().await?;
        // Serializes registration changes per contract, so the union is never stale.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("contract:{network}:{contract}"))
            .execute(&mut *tx)
            .await?;
        let created: bool = sqlx::query_scalar(
            "INSERT INTO tenant_contracts (tenant_id, network, contract_id, topic_filters)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (tenant_id, network, contract_id)
             DO UPDATE SET topic_filters = EXCLUDED.topic_filters, updated_at = now()
             RETURNING (xmax = 0)",
        )
        .bind(tenant_id)
        .bind(network.as_str())
        .bind(contract.as_str())
        .bind(filters)
        .fetch_one(&mut *tx)
        .await?;
        sync_contract(&mut tx, network, contract).await?;
        tx.commit().await?;
        Ok(created)
    }

    /// Unregisters a contract for a tenant. Returns false if it was not registered there.
    /// The contract stops being watched when no tenant registers it; stored events stay.
    pub async fn remove_contract(
        &self,
        tenant_id: i64,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<bool> {
        let mut tx = self.pool().begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("contract:{network}:{contract}"))
            .execute(&mut *tx)
            .await?;
        let n = sqlx::query(
            "DELETE FROM tenant_contracts WHERE tenant_id = $1 AND network = $2 AND contract_id = $3",
        )
        .bind(tenant_id)
        .bind(network.as_str())
        .bind(contract.as_str())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        sync_contract(&mut tx, network, contract).await?;
        tx.commit().await?;
        Ok(n == 1)
    }

    /// A tenant's registrations, with its own topic filters, by network and contract.
    pub async fn tenant_contracts(
        &self,
        tenant_id: i64,
        network: Option<Network>,
    ) -> Result<Vec<(Network, WatchedContract)>> {
        let rows = sqlx::query(
            "SELECT tc.network, tc.contract_id, tc.topic_filters,
                    c.executable_kind, c.wasm_hash, c.external_owner, c.external_tag,
                    c.executable_ledger
             FROM tenant_contracts tc
             JOIN contracts c ON c.network = tc.network AND c.contract_id = tc.contract_id
             WHERE tc.tenant_id = $1 AND ($2::text IS NULL OR tc.network = $2)
             ORDER BY tc.network, tc.contract_id",
        )
        .bind(tenant_id)
        .bind(network.map(Network::as_str))
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                let n = parse_network(&r.try_get::<String, _>("network")?)?;
                let ledger: Option<i64> = r.try_get("executable_ledger")?;
                Ok((
                    n,
                    WatchedContract {
                        contract: parse_contract(&r.try_get::<String, _>("contract_id")?)?,
                        executable: crate::contracts::executable(r)?,
                        executable_ledger: ledger
                            .map(|l| to_u32(l, "executable_ledger"))
                            .transpose()?,
                        topic_filters: filters_from(r.try_get("topic_filters")?)?,
                    },
                ))
            })
            .collect()
    }

    /// One of a tenant's registrations, with its own topic filters.
    pub async fn tenant_contract(
        &self,
        tenant_id: i64,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<Option<WatchedContract>> {
        let Some(mut w) = self.contract(network, contract).await? else {
            return Ok(None);
        };
        let f: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT topic_filters FROM tenant_contracts
             WHERE tenant_id = $1 AND network = $2 AND contract_id = $3",
        )
        .bind(tenant_id)
        .bind(network.as_str())
        .bind(contract.as_str())
        .fetch_optional(self.pool())
        .await?;
        let Some(f) = f else { return Ok(None) };
        w.topic_filters = filters_from(f)?;
        Ok(Some(w))
    }

    /// How many contracts and webhooks a tenant has.
    pub async fn tenant_counts(&self, tenant_id: i64) -> Result<(u32, u32)> {
        let r = sqlx::query(
            "SELECT (SELECT count(*) FROM tenant_contracts WHERE tenant_id = $1) AS contracts,
                    (SELECT count(*) FROM webhook_subscriptions WHERE tenant_id = $1) AS webhooks",
        )
        .bind(tenant_id)
        .fetch_one(self.pool())
        .await?;
        let c: i64 = r.try_get("contracts")?;
        let w: i64 = r.try_get("webhooks")?;
        Ok((to_u32(c, "contracts")?, to_u32(w, "webhooks")?))
    }

    /// Deletes events past every watching tenant's retention, up to `batch` rows per
    /// contract per call. Contracts any tenant keeps forever, and unwatched contracts,
    /// are left alone. Returns the number of events deleted.
    pub async fn apply_retention(&self, batch: u32) -> Result<u64> {
        let rows = sqlx::query(
            "SELECT tc.network, tc.contract_id,
                    max(COALESCE(t.retention_days, p.retention_days)) AS days
             FROM tenant_contracts tc
             JOIN tenants t ON t.id = tc.tenant_id
             JOIN plans p ON p.id = t.plan_id
             GROUP BY tc.network, tc.contract_id
             HAVING bool_and(COALESCE(t.retention_days, p.retention_days) IS NOT NULL)",
        )
        .fetch_all(self.pool())
        .await?;
        let mut deleted = 0;
        for r in rows {
            let network: String = r.try_get("network")?;
            let contract: String = r.try_get("contract_id")?;
            let days: i32 = r.try_get("days")?;
            deleted += sqlx::query(
                "DELETE FROM events WHERE (network, ledger, tx_index, event_index) IN (
                    SELECT network, ledger, tx_index, event_index FROM events
                    WHERE network = $1 AND contract_id = $2
                      AND close_time < now() - make_interval(days => $3)
                    LIMIT $4)",
            )
            .bind(&network)
            .bind(&contract)
            .bind(days)
            .bind(i64::from(batch))
            .execute(self.pool())
            .await?
            .rows_affected();
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union_of_filters() {
        let f = |s: &str| TopicFilter(vec![serde_json::json!(s), serde_json::json!("**")]);
        assert_eq!(
            union_filters(vec![vec![f("a")], vec![f("b"), f("a")]]),
            vec![f("a"), f("b")]
        );
        assert!(union_filters(vec![vec![f("a")], vec![]]).is_empty());
    }

    #[test]
    fn key_prefixes() {
        assert_eq!(key_prefix("tide_0123456789ab_secret"), Some("0123456789ab"));
        assert_eq!(key_prefix("tide_short_secret"), None);
        assert_eq!(key_prefix("0123456789ab_secret"), None);
        assert_eq!(key_prefix("tide_0123456789ab_"), None);
    }
}
