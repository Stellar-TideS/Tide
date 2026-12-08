//! Webhook subscriptions, delivery log, dead letters and replay.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tide_core::{EventPosition, FieldFilter, MAX_FIELD_FILTERS, TopicFilter};
use tide_store::{
    AttemptLog, NewSubscription, OutboxItem, Subscription, SubscriptionStatus, SubscriptionUpdate,
};
use utoipa::{IntoParams, ToSchema};

use crate::AppState;
use crate::contracts::{parse_contract, parse_network};
use crate::error::{ApiError, ApiResult, ErrorBody};
use crate::extract::{ApiJson, ApiQuery};
use crate::tenancy::Caller;

const MAX_PAGE: u32 = 500;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WebhookDto {
    pub id: i64,
    pub network: String,
    pub contract_id: String,
    pub url: String,
    #[schema(value_type = Vec<Vec<Object>>)]
    pub topic_filters: Value,
    #[schema(value_type = Vec<Object>)]
    pub field_filters: Value,
    /// `active` or `disabled`.
    pub status: String,
    pub consecutive_failures: u32,
    /// Why it was disabled, by the worker or by a user.
    pub disabled_reason: Option<String>,
    pub disabled_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<&Subscription> for WebhookDto {
    fn from(s: &Subscription) -> Self {
        Self {
            id: s.id,
            network: s.network.to_string(),
            contract_id: s.contract.to_string(),
            url: s.url.clone(),
            topic_filters: serde_json::to_value(&s.topic_filters).unwrap_or(Value::Null),
            field_filters: serde_json::to_value(&s.field_filters).unwrap_or(Value::Null),
            status: s.status.as_str().to_owned(),
            consecutive_failures: s.consecutive_failures,
            disabled_reason: s.disabled_reason.clone(),
            disabled_at: s.disabled_at,
            created_at: s.created_at,
            updated_at: s.updated_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WebhookWithSecret {
    pub webhook: WebhookDto,
    /// HMAC signing secret. Only returned on creation and rotation; store it.
    pub secret: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateWebhook {
    pub network: String,
    /// A registered contract.
    pub contract_id: String,
    /// `http` or `https` endpoint.
    pub url: String,
    /// Deliver only events matching one of these (RPC `getEvents` semantics); empty means all.
    #[serde(default)]
    #[schema(value_type = Vec<Vec<Object>>)]
    pub topic_filters: Vec<TopicFilter>,
    /// Deliver only events matching all of these.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub field_filters: Vec<FieldFilter>,
}

#[derive(Debug, Default, Deserialize, ToSchema)]
pub struct UpdateWebhook {
    pub url: Option<String>,
    #[schema(value_type = Option<Vec<Vec<Object>>>)]
    pub topic_filters: Option<Vec<TopicFilter>>,
    #[schema(value_type = Option<Vec<Object>>)]
    pub field_filters: Option<Vec<FieldFilter>>,
    /// `true` re-enables (clearing the failure count); `false` disables.
    pub enabled: Option<bool>,
    /// Issue a new signing secret; the old one stops working immediately.
    #[serde(default)]
    pub rotate_secret: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DeliveryDto {
    /// Attempt id; pass as `before` to page back.
    pub id: i64,
    pub event_id: String,
    pub attempt: u32,
    pub attempted_at: DateTime<Utc>,
    /// `delivered`, `retry` or `dead`.
    pub outcome: String,
    pub status_code: Option<u16>,
    pub error: Option<String>,
    pub duration_ms: u32,
}

impl From<AttemptLog> for DeliveryDto {
    fn from(a: AttemptLog) -> Self {
        Self {
            id: a.id,
            event_id: a.position.to_string(),
            attempt: a.attempt,
            attempted_at: a.attempted_at,
            outcome: a.outcome,
            status_code: a.status_code,
            error: a.error,
            duration_ms: a.duration_ms,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DeadLetterDto {
    pub event_id: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub dead_at: DateTime<Utc>,
}

impl From<OutboxItem> for DeadLetterDto {
    fn from(o: OutboxItem) -> Self {
        Self {
            event_id: o.position.to_string(),
            attempts: o.attempts,
            last_error: o.last_error,
            dead_at: o.updated_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DeadLetterPage {
    pub dead_letters: Vec<DeadLetterDto>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct ReplayRange {
    pub from_ledger: u32,
    pub to_ledger: u32,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Queued {
    /// Deliveries queued.
    pub queued: u64,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListParams {
    pub network: Option<String>,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct LogParams {
    /// Attempts older than this attempt id.
    pub before: Option<i64>,
    /// 1 to 500, default 100.
    pub limit: Option<u32>,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DeadParams {
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
    /// 1 to 500, default 100.
    pub limit: Option<u32>,
}

fn page_limit(limit: Option<u32>) -> ApiResult<u32> {
    let l = limit.unwrap_or(100);
    if (1..=MAX_PAGE).contains(&l) {
        Ok(l)
    } else {
        Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {MAX_PAGE}"
        )))
    }
}

fn check_filters(topics: &[TopicFilter], fields: &[FieldFilter]) -> ApiResult<()> {
    for f in topics {
        f.validate()
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    }
    if fields.len() > MAX_FIELD_FILTERS {
        return Err(ApiError::BadRequest(format!(
            "at most {MAX_FIELD_FILTERS} field filters"
        )));
    }
    for f in fields {
        f.validate()
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    }
    Ok(())
}

fn check_url(st: &AppState, url: &str) -> ApiResult<()> {
    tide_webhooks::validate_url(url, st.block_private)
        .map(|_| ())
        .map_err(|e| ApiError::BadRequest(e.to_string()))
}

fn secrets(st: &AppState) -> ApiResult<&tide_webhooks::SecretBox> {
    st.secrets.as_ref().ok_or_else(|| {
        ApiError::Unavailable("webhooks need TIDE_SECRET_KEY to be configured".into())
    })
}

/// A subscription of the caller's tenant.
async fn load(st: &AppState, c: &Caller, id: i64) -> ApiResult<Subscription> {
    st.store
        .subscription(id)
        .await?
        .filter(|s| s.tenant_id == c.id())
        .ok_or_else(|| ApiError::NotFound(format!("webhook {id} not found")))
}

/// Create a webhook subscription. The response holds the signing secret, shown only once.
#[utoipa::path(
    post, path = "/v1/webhooks", tag = "webhooks",
    request_body = CreateWebhook,
    responses(
        (status = 201, body = WebhookWithSecret),
        (status = 400, body = ErrorBody),
        (status = 403, description = "Plan webhook limit reached", body = ErrorBody),
        (status = 503, body = ErrorBody, description = "No server key configured"),
    ),
    security(("bearer" = []))
)]
pub async fn create(
    State(st): State<AppState>,
    c: Caller,
    ApiJson(req): ApiJson<CreateWebhook>,
) -> ApiResult<(StatusCode, Json<WebhookWithSecret>)> {
    let network = parse_network(&req.network)?;
    let contract = parse_contract(&req.contract_id)?;
    check_url(&st, &req.url)?;
    check_filters(&req.topic_filters, &req.field_filters)?;
    let boxer = secrets(&st)?;
    if st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .is_none()
    {
        return Err(ApiError::BadRequest(format!(
            "{contract} is not registered on {network}; register it first"
        )));
    }
    let (_, have) = st.store.tenant_counts(c.id()).await?;
    Caller::check_count("webhooks", have, c.tenant.plan.max_webhooks)?;
    let secret = tide_webhooks::secret::generate();
    let encrypted = boxer
        .encrypt(&secret)
        .map_err(|e| ApiError::Unavailable(e.to_string()))?;
    let sub = st
        .store
        .create_subscription(&NewSubscription {
            tenant_id: c.id(),
            network,
            contract,
            url: req.url,
            topic_filters: req.topic_filters,
            field_filters: req.field_filters,
            secret: encrypted,
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(WebhookWithSecret {
            webhook: WebhookDto::from(&sub),
            secret: Some(secret),
        }),
    ))
}

/// List webhook subscriptions.
#[utoipa::path(
    get, path = "/v1/webhooks", tag = "webhooks",
    params(ListParams),
    responses((status = 200, body = Vec<WebhookDto>)),
    security(("bearer" = []))
)]
pub async fn list(
    State(st): State<AppState>,
    c: Caller,
    ApiQuery(p): ApiQuery<ListParams>,
) -> ApiResult<Json<Vec<WebhookDto>>> {
    let network = p.network.as_deref().map(parse_network).transpose()?;
    let subs = st.store.subscriptions(Some(c.id()), network).await?;
    Ok(Json(subs.iter().map(WebhookDto::from).collect()))
}

/// Get a webhook subscription.
#[utoipa::path(
    get, path = "/v1/webhooks/{id}", tag = "webhooks",
    params(("id" = i64, Path)),
    responses((status = 200, body = WebhookDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn get(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<Json<WebhookDto>> {
    Ok(Json(WebhookDto::from(&load(&st, &c, id).await?)))
}

/// Change a subscription's URL or filters, enable or disable it, or rotate its secret.
/// Filter changes apply to events committed from now on.
#[utoipa::path(
    patch, path = "/v1/webhooks/{id}", tag = "webhooks",
    params(("id" = i64, Path)),
    request_body = UpdateWebhook,
    responses(
        (status = 200, body = WebhookWithSecret),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn update(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
    ApiJson(req): ApiJson<UpdateWebhook>,
) -> ApiResult<Json<WebhookWithSecret>> {
    load(&st, &c, id).await?;
    if let Some(url) = &req.url {
        check_url(&st, url)?;
    }
    check_filters(
        req.topic_filters.as_deref().unwrap_or_default(),
        req.field_filters.as_deref().unwrap_or_default(),
    )?;
    let (secret, encrypted) = if req.rotate_secret {
        let s = tide_webhooks::secret::generate();
        let e = secrets(&st)?
            .encrypt(&s)
            .map_err(|e| ApiError::Unavailable(e.to_string()))?;
        (Some(s), Some(e))
    } else {
        (None, None)
    };
    let u = SubscriptionUpdate {
        url: req.url,
        topic_filters: req.topic_filters,
        field_filters: req.field_filters,
        enable: req.enabled == Some(true),
        disable: (req.enabled == Some(false)).then(|| "disabled by user".to_owned()),
        secret: encrypted,
    };
    let sub = st
        .store
        .update_subscription(id, &u)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("webhook {id} not found")))?;
    Ok(Json(WebhookWithSecret {
        webhook: WebhookDto::from(&sub),
        secret,
    }))
}

/// Delete a subscription with its queue and delivery log.
#[utoipa::path(
    delete, path = "/v1/webhooks/{id}", tag = "webhooks",
    params(("id" = i64, Path)),
    responses((status = 204, description = "Deleted"), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn remove(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<StatusCode> {
    load(&st, &c, id).await?;
    if st.store.delete_subscription(id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!("webhook {id} not found")))
    }
}

/// The delivery log: every attempt, newest first.
#[utoipa::path(
    get, path = "/v1/webhooks/{id}/deliveries", tag = "webhooks",
    params(("id" = i64, Path), LogParams),
    responses((status = 200, body = Vec<DeliveryDto>), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn deliveries(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
    ApiQuery(p): ApiQuery<LogParams>,
) -> ApiResult<Json<Vec<DeliveryDto>>> {
    let limit = page_limit(p.limit)?;
    load(&st, &c, id).await?;
    let log = st.store.delivery_log(id, p.before, limit).await?;
    Ok(Json(log.into_iter().map(DeliveryDto::from).collect()))
}

/// Dead-lettered events, oldest first.
#[utoipa::path(
    get, path = "/v1/webhooks/{id}/dead-letters", tag = "webhooks",
    params(("id" = i64, Path), DeadParams),
    responses((status = 200, body = DeadLetterPage), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn dead_letters(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
    ApiQuery(p): ApiQuery<DeadParams>,
) -> ApiResult<Json<DeadLetterPage>> {
    let limit = page_limit(p.limit)?;
    let after = p
        .cursor
        .as_deref()
        .map(|c| {
            c.parse::<EventPosition>()
                .map_err(|e| ApiError::BadRequest(e.to_string()))
        })
        .transpose()?;
    load(&st, &c, id).await?;
    let mut items = st.store.dead_letters(id, after, limit + 1).await?;
    let more = items.len() > limit as usize;
    items.truncate(limit as usize);
    let next_cursor = if more {
        items.last().map(|i| i.position.to_string())
    } else {
        None
    };
    Ok(Json(DeadLetterPage {
        dead_letters: items.into_iter().map(DeadLetterDto::from).collect(),
        next_cursor,
    }))
}

/// Queue every dead letter for delivery again.
#[utoipa::path(
    post, path = "/v1/webhooks/{id}/dead-letters/replay", tag = "webhooks",
    params(("id" = i64, Path)),
    responses((status = 200, body = Queued), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn replay_dead(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<Json<Queued>> {
    load(&st, &c, id).await?;
    let queued = st.store.replay_dead_letters(id).await?;
    Ok(Json(Queued { queued }))
}

/// Queue stored events in a ledger range for delivery again, using the current filters.
/// Events already delivered are sent again with the same idempotency key.
#[utoipa::path(
    post, path = "/v1/webhooks/{id}/replay", tag = "webhooks",
    params(("id" = i64, Path)),
    request_body = ReplayRange,
    responses(
        (status = 200, body = Queued),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn replay(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
    ApiJson(r): ApiJson<ReplayRange>,
) -> ApiResult<Json<Queued>> {
    if r.from_ledger > r.to_ledger {
        return Err(ApiError::BadRequest(
            "from_ledger is after to_ledger".into(),
        ));
    }
    let sub = load(&st, &c, id).await?;
    c.check_event_quota(&st.store).await?;
    if sub.status == SubscriptionStatus::Disabled {
        return Err(ApiError::BadRequest(
            "webhook is disabled; enable it before replaying".into(),
        ));
    }
    let queued = st
        .store
        .replay_range(id, r.from_ledger, r.to_ledger)
        .await?;
    Ok(Json(Queued { queued }))
}
