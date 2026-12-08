//! Who is calling: tenant authentication, rate limits, quotas, usage metering, and the
//! account, usage and API key endpoints.
//!
//! Single-tenant mode (the default) serves the built-in `default` tenant, authenticated by
//! the static `TIDE_API_TOKENS`. Multi-tenant mode accepts only tenant API keys.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::FromRequestParts;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use tide_store::{ApiKey, DEFAULT_TENANT, Metric, Store, Tenant, TenantStatus, period_of};
use tracing::warn;
use utoipa::{IntoParams, ToSchema};

use crate::AppState;
use crate::error::{ApiError, ApiResult, ErrorBody};
use crate::extract::{ApiJson, ApiQuery};

/// How long a verified key or tenant is trusted before it is read again. Bounds how long
/// a revoked key, a suspension or a plan change takes to apply on each API process.
const CACHE_TTL: Duration = Duration::from_secs(30);

/// The authenticated tenant of a request.
#[derive(Debug, Clone)]
pub struct Caller {
    pub tenant: Tenant,
    /// Multi-tenant mode: only the tenant's own contracts and events are visible.
    pub scoped: bool,
}

impl Caller {
    pub fn id(&self) -> i64 {
        self.tenant.id
    }

    /// Fails if the tenant has used its monthly event quota.
    pub async fn check_event_quota(&self, store: &Store) -> ApiResult<()> {
        let Some(max) = self.tenant.plan.max_events_per_month else {
            return Ok(());
        };
        let used = store.events_this_month(self.id()).await?;
        if used >= max {
            return Err(ApiError::EventQuotaExceeded(format!(
                "monthly event quota of {max} reached ({used} used); it resets on the 1st (UTC)"
            )));
        }
        Ok(())
    }

    /// Fails if adding one more would exceed `max`.
    pub fn check_count(what: &str, have: u32, max: Option<u32>) -> ApiResult<()> {
        match max {
            Some(m) if have >= m => Err(ApiError::QuotaExceeded(format!(
                "plan allows {m} {what}; delete one or change plan"
            ))),
            _ => Ok(()),
        }
    }

    /// Earliest close time the tenant may see.
    pub fn visible_from(&self) -> Option<DateTime<Utc>> {
        self.tenant
            .retention_days()
            .map(|d| Utc::now() - chrono::Duration::days(i64::from(d)))
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _: &S,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<Caller>()
            .cloned()
            .ok_or(ApiError::Unauthorized)
    }
}

/// Process-local tenancy state.
#[derive(Default)]
pub struct Tenancy {
    keys: Mutex<HashMap<[u8; 32], (Instant, i64, Tenant)>>,
    default_tenant: Mutex<Option<(Instant, Tenant)>>,
    buckets: Mutex<HashMap<i64, (f64, Instant)>>,
    requests: Mutex<HashMap<i64, u64>>,
    used_keys: Mutex<HashSet<i64>>,
}

impl Tenancy {
    async fn tenant_for_key(&self, store: &Store, key: &str) -> ApiResult<Option<Tenant>> {
        let digest = crate::sha256(key.as_bytes());
        if let Ok(cache) = self.keys.lock()
            && let Some((at, id, t)) = cache.get(&digest)
            && at.elapsed() < CACHE_TTL
        {
            if let Ok(mut used) = self.used_keys.lock() {
                used.insert(*id);
            }
            return Ok(Some(t.clone()));
        }
        let Some((id, t)) = store.authenticate(key).await? else {
            return Ok(None);
        };
        if let Ok(mut cache) = self.keys.lock() {
            if cache.len() > 10_000 {
                cache.retain(|_, (at, _, _)| at.elapsed() < CACHE_TTL);
            }
            cache.insert(digest, (Instant::now(), id, t.clone()));
        }
        if let Ok(mut used) = self.used_keys.lock() {
            used.insert(id);
        }
        Ok(Some(t))
    }

    async fn default_tenant(&self, store: &Store) -> ApiResult<Tenant> {
        if let Ok(c) = self.default_tenant.lock()
            && let Some((at, t)) = c.as_ref()
            && at.elapsed() < CACHE_TTL
        {
            return Ok(t.clone());
        }
        let t = store
            .tenant(DEFAULT_TENANT)
            .await?
            .ok_or_else(|| ApiError::Unavailable("the default tenant is missing".into()))?;
        if let Ok(mut c) = self.default_tenant.lock() {
            *c = Some((Instant::now(), t.clone()));
        }
        Ok(t)
    }

    /// Takes a token from the tenant's bucket; returns the wait if it is empty.
    fn take(&self, t: &Tenant) -> Option<Duration> {
        let rate = f64::from(t.plan.rate_limit_per_sec?);
        let burst = f64::from(
            t.plan
                .rate_limit_burst
                .unwrap_or(t.plan.rate_limit_per_sec?),
        );
        let mut b = self.buckets.lock().ok()?;
        let now = Instant::now();
        let (tokens, last) = b.entry(t.id).or_insert((burst, now));
        *tokens = (*tokens + now.duration_since(*last).as_secs_f64() * rate).min(burst);
        *last = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            None
        } else {
            Some(Duration::from_secs_f64((1.0 - *tokens) / rate))
        }
    }

    fn count_request(&self, tenant: i64) {
        if let Ok(mut r) = self.requests.lock() {
            *r.entry(tenant).or_default() += 1;
        }
    }

    /// Writes buffered request counts and key use.
    pub async fn flush(&self, store: &Store) {
        let counts: Vec<(i64, Metric, u64)> = match self.requests.lock() {
            Ok(mut r) => r
                .drain()
                .map(|(t, n)| (t, Metric::ApiRequests, n))
                .collect(),
            Err(_) => Vec::new(),
        };
        let keys: Vec<i64> = match self.used_keys.lock() {
            Ok(mut k) => k.drain().collect(),
            Err(_) => Vec::new(),
        };
        if !counts.is_empty()
            && let Err(e) = store.record_usage(&counts).await
        {
            warn!(error = %e, "recording API usage failed");
        }
        if !keys.is_empty()
            && let Err(e) = store.touch_api_keys(&keys).await
        {
            warn!(error = %e, "recording API key use failed");
        }
    }
}

/// Resolves the caller, then applies suspension, rate limits and request metering.
pub(crate) async fn auth(
    State(st): State<AppState>,
    headers: HeaderMap,
    mut req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim);
    let tenant = if st.multi_tenant {
        let token = token.ok_or(ApiError::Unauthorized)?;
        st.tenancy
            .tenant_for_key(&st.store, token)
            .await?
            .ok_or(ApiError::Unauthorized)?
    } else {
        if !st.token_hashes.is_empty() {
            let token = token.ok_or(ApiError::Unauthorized)?;
            // Comparing digests keeps timing independent of how much of the token matches.
            if !st.token_hashes.contains(&crate::sha256(token.as_bytes())) {
                return Err(ApiError::Unauthorized);
            }
        }
        st.tenancy.default_tenant(&st.store).await?
    };
    if tenant.status == TenantStatus::Suspended {
        return Err(ApiError::Forbidden("tenant is suspended".into()));
    }
    if st.multi_tenant {
        if let Some(wait) = st.tenancy.take(&tenant) {
            return Err(ApiError::RateLimited(wait));
        }
        st.tenancy.count_request(tenant.id);
    }
    req.extensions_mut().insert(Caller {
        tenant,
        scoped: st.multi_tenant,
    });
    Ok(next.run(req).await)
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PlanDto {
    pub id: String,
    pub max_contracts: Option<u32>,
    pub max_webhooks: Option<u32>,
    pub max_events_per_month: Option<u64>,
    pub rate_limit_per_sec: Option<u32>,
    pub rate_limit_burst: Option<u32>,
    pub retention_days: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct AccountDto {
    pub tenant_id: i64,
    pub name: String,
    /// `active` or `suspended`.
    pub status: String,
    /// `null` means unlimited.
    pub plan: PlanDto,
    /// Days of events visible to queries; `null` means all.
    pub retention_days: Option<u32>,
    pub contracts: u32,
    pub webhooks: u32,
    /// Counted against `max_events_per_month`: events indexed plus events backfilled.
    pub events_this_month: u64,
    /// Usage so far this month, by metric.
    pub usage_this_month: HashMap<String, u64>,
}

/// The caller's tenant: plan, limits and usage this month.
#[utoipa::path(
    get, path = "/v1/account", tag = "account",
    responses((status = 200, body = AccountDto)),
    security(("bearer" = []))
)]
pub async fn account(State(st): State<AppState>, c: Caller) -> ApiResult<Json<AccountDto>> {
    let t = &c.tenant;
    let (contracts, webhooks) = st.store.tenant_counts(t.id).await?;
    let month = period_of(Utc::now());
    let usage: HashMap<String, u64> = st
        .store
        .usage(t.id, month, month)
        .await?
        .into_iter()
        .map(|(_, m, n)| (m, n))
        .collect();
    let events_this_month = tide_store::EVENT_METRICS
        .iter()
        .filter_map(|m| usage.get(*m))
        .sum();
    let p = &t.plan;
    Ok(Json(AccountDto {
        tenant_id: t.id,
        name: t.name.clone(),
        status: t.status.as_str().into(),
        plan: PlanDto {
            id: p.id.clone(),
            max_contracts: p.max_contracts,
            max_webhooks: p.max_webhooks,
            max_events_per_month: p.max_events_per_month,
            rate_limit_per_sec: p.rate_limit_per_sec,
            rate_limit_burst: p.rate_limit_burst,
            retention_days: p.retention_days,
        },
        retention_days: t.retention_days(),
        contracts,
        webhooks,
        events_this_month,
        usage_this_month: usage,
    }))
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct UsageParams {
    /// First month, `YYYY-MM` (default: 11 months before `to`).
    pub from: Option<String>,
    /// Last month, `YYYY-MM` (default: this month).
    pub to: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct UsageMonth {
    /// `YYYY-MM`.
    pub month: String,
    /// `events_indexed`, `events_backfilled`, `webhook_deliveries`, `api_requests`.
    pub metrics: HashMap<String, u64>,
}

fn parse_month(s: &str) -> ApiResult<NaiveDate> {
    NaiveDate::parse_from_str(&format!("{s}-01"), "%Y-%m-%d")
        .map_err(|_| ApiError::BadRequest(format!("month must be YYYY-MM, got {s:?}")))
}

/// Usage by month, for billing. Metered in multi-tenant mode.
#[utoipa::path(
    get, path = "/v1/usage", tag = "account",
    params(UsageParams),
    responses((status = 200, body = Vec<UsageMonth>), (status = 400, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn usage(
    State(st): State<AppState>,
    c: Caller,
    ApiQuery(p): ApiQuery<UsageParams>,
) -> ApiResult<Json<Vec<UsageMonth>>> {
    let to = match &p.to {
        Some(s) => parse_month(s)?,
        None => period_of(Utc::now()),
    };
    let from = match &p.from {
        Some(s) => parse_month(s)?,
        None => {
            let months = to.year() * 12 + to.month0() as i32 - 11;
            NaiveDate::from_ymd_opt(months.div_euclid(12), months.rem_euclid(12) as u32 + 1, 1)
                .unwrap_or(to)
        }
    };
    if from > to {
        return Err(ApiError::BadRequest("from is after to".into()));
    }
    let mut out: Vec<UsageMonth> = Vec::new();
    for (period, metric, n) in st.store.usage(c.id(), from, to).await? {
        let month = period.format("%Y-%m").to_string();
        match out.last_mut() {
            Some(m) if m.month == month => {
                m.metrics.insert(metric, n);
            }
            _ => out.push(UsageMonth {
                month,
                metrics: HashMap::from([(metric, n)]),
            }),
        }
    }
    Ok(Json(out))
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ApiKeyDto {
    pub id: i64,
    /// Identifies the key; the key itself starts with `tide_<prefix>_`.
    pub prefix: String,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

impl From<ApiKey> for ApiKeyDto {
    fn from(k: ApiKey) -> Self {
        Self {
            id: k.id,
            prefix: k.prefix,
            name: k.name,
            created_at: k.created_at,
            last_used_at: k.last_used_at,
            revoked_at: k.revoked_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NewApiKey {
    pub api_key: ApiKeyDto,
    /// The key. Shown only once; store it.
    pub key: String,
}

#[derive(Debug, Default, Deserialize, ToSchema)]
pub struct CreateApiKey {
    #[serde(default)]
    pub name: String,
}

fn keys_enabled(st: &AppState) -> ApiResult<()> {
    if st.multi_tenant {
        Ok(())
    } else {
        Err(ApiError::BadRequest(
            "API keys are used in multi-tenant mode only; this server uses TIDE_API_TOKENS".into(),
        ))
    }
}

/// The caller's API keys.
#[utoipa::path(
    get, path = "/v1/keys", tag = "account",
    responses((status = 200, body = Vec<ApiKeyDto>), (status = 400, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn list_keys(State(st): State<AppState>, c: Caller) -> ApiResult<Json<Vec<ApiKeyDto>>> {
    keys_enabled(&st)?;
    let keys = st.store.api_keys(c.id()).await?;
    Ok(Json(keys.into_iter().map(Into::into).collect()))
}

/// Create an API key for the caller's tenant. The key is shown only in this response.
#[utoipa::path(
    post, path = "/v1/keys", tag = "account",
    request_body = CreateApiKey,
    responses((status = 201, body = NewApiKey), (status = 400, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn create_key(
    State(st): State<AppState>,
    c: Caller,
    ApiJson(req): ApiJson<CreateApiKey>,
) -> ApiResult<(StatusCode, Json<NewApiKey>)> {
    keys_enabled(&st)?;
    let (k, key) = st.store.create_api_key(c.id(), &req.name).await?;
    Ok((
        StatusCode::CREATED,
        Json(NewApiKey {
            api_key: k.into(),
            key,
        }),
    ))
}

/// Revoke one of the caller's API keys. Takes effect within 30 seconds on every server.
#[utoipa::path(
    delete, path = "/v1/keys/{id}", tag = "account",
    params(("id" = i64, Path)),
    responses((status = 204, description = "Revoked"), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn revoke_key(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<StatusCode> {
    keys_enabled(&st)?;
    if st.store.revoke_api_key(id, Some(c.id())).await? {
        if let Ok(mut cache) = st.tenancy.keys.lock() {
            cache.clear();
        }
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!("no active API key {id}")))
    }
}
