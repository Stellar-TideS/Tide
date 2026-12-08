//! Backfill jobs.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tide_store::{BackfillJob, NewBackfill};
use utoipa::{IntoParams, ToSchema};

use crate::AppState;
use crate::contracts::{parse_contract, parse_network};
use crate::error::{ApiError, ApiResult, ErrorBody};
use crate::extract::{ApiJson, ApiQuery};
use crate::tenancy::Caller;

const MAX_PAGE: u32 = 500;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BackfillDto {
    pub id: i64,
    pub network: String,
    pub contract_id: String,
    pub from_ledger: u32,
    /// `null` until the job starts and resolves it from live ingestion.
    pub to_ledger: Option<u32>,
    pub deliver_webhooks: bool,
    /// `pending`, `running`, `done`, `failed` or `cancelled`.
    pub status: String,
    /// Highest ledger still to do; jobs run from `to_ledger` down to `from_ledger`.
    pub next_ledger: Option<u32>,
    pub ledgers_done: u64,
    /// Events newly stored by this job.
    pub events_stored: u64,
    /// Fraction of the range done, once the range is known.
    pub progress: Option<f64>,
    pub failures: u32,
    /// Last error, or why the job is waiting.
    pub error: Option<String>,
    pub retry_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl From<BackfillJob> for BackfillDto {
    fn from(j: BackfillJob) -> Self {
        let progress = match (j.to_ledger, j.next_ledger) {
            _ if j.status == tide_store::JobStatus::Done => Some(1.0),
            (Some(to), Some(next)) => {
                let total = f64::from(to - j.from_ledger) + 1.0;
                let left = f64::from(next.saturating_add(1).saturating_sub(j.from_ledger));
                Some(((total - left) / total).clamp(0.0, 1.0))
            }
            _ => None,
        };
        Self {
            id: j.id,
            network: j.network.to_string(),
            contract_id: j.contract.to_string(),
            from_ledger: j.from_ledger,
            to_ledger: j.to_ledger,
            deliver_webhooks: j.deliver_webhooks,
            status: j.status.as_str().into(),
            next_ledger: j.next_ledger,
            ledgers_done: j.ledgers_done,
            events_stored: j.events_stored,
            progress,
            failures: j.failures,
            error: j.error,
            retry_at: j.retry_at,
            created_at: j.created_at,
            updated_at: j.updated_at,
            started_at: j.started_at,
            finished_at: j.finished_at,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateBackfill {
    pub network: String,
    /// A registered contract.
    pub contract_id: String,
    pub from_ledger: u32,
    /// Inclusive. Omit to stop just before the first ledger live ingestion read for the
    /// contract.
    pub to_ledger: Option<u32>,
    /// Send the backfilled events to the contract's webhooks once the job is done.
    #[serde(default)]
    pub deliver_webhooks: bool,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListParams {
    pub network: Option<String>,
    /// Jobs older than this job id.
    pub before: Option<i64>,
    /// 1 to 500, default 100.
    pub limit: Option<u32>,
}

/// A job of the caller's tenant.
async fn load(st: &AppState, c: &Caller, id: i64) -> ApiResult<BackfillJob> {
    st.store
        .backfill(id)
        .await?
        .filter(|j| j.tenant_id == c.id())
        .ok_or_else(|| ApiError::NotFound(format!("backfill job {id} not found")))
}

/// Queue a backfill job for a registered contract.
#[utoipa::path(
    post, path = "/v1/backfills", tag = "backfills",
    request_body = CreateBackfill,
    responses((status = 201, body = BackfillDto), (status = 400, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn create(
    State(st): State<AppState>,
    c: Caller,
    ApiJson(req): ApiJson<CreateBackfill>,
) -> ApiResult<(StatusCode, Json<BackfillDto>)> {
    let network = parse_network(&req.network)?;
    let contract = parse_contract(&req.contract_id)?;
    if req.from_ledger == 0 {
        return Err(ApiError::BadRequest("from_ledger must be positive".into()));
    }
    if req.to_ledger.is_some_and(|t| t < req.from_ledger) {
        return Err(ApiError::BadRequest(
            "to_ledger is before from_ledger".into(),
        ));
    }
    if st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .is_none()
    {
        return Err(ApiError::BadRequest(format!(
            "{contract} is not registered on {network}"
        )));
    }
    let job = st
        .store
        .create_backfill(&NewBackfill {
            tenant_id: c.id(),
            network,
            contract,
            from_ledger: req.from_ledger,
            to_ledger: req.to_ledger,
            deliver_webhooks: req.deliver_webhooks,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(job.into())))
}

/// List backfill jobs, newest first.
#[utoipa::path(
    get, path = "/v1/backfills", tag = "backfills",
    params(ListParams),
    responses((status = 200, body = Vec<BackfillDto>), (status = 400, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn list(
    State(st): State<AppState>,
    c: Caller,
    ApiQuery(p): ApiQuery<ListParams>,
) -> ApiResult<Json<Vec<BackfillDto>>> {
    let network = p.network.as_deref().map(parse_network).transpose()?;
    let limit = p.limit.unwrap_or(100);
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {MAX_PAGE}"
        )));
    }
    let jobs = st
        .store
        .backfills(Some(c.id()), network, p.before, limit)
        .await?;
    Ok(Json(jobs.into_iter().map(Into::into).collect()))
}

/// Get a backfill job and its progress.
#[utoipa::path(
    get, path = "/v1/backfills/{id}", tag = "backfills",
    params(("id" = i64, Path)),
    responses((status = 200, body = BackfillDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn get(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<Json<BackfillDto>> {
    Ok(Json(load(&st, &c, id).await?.into()))
}

/// Cancel a pending or running job. Pages already stored are kept.
#[utoipa::path(
    delete, path = "/v1/backfills/{id}", tag = "backfills",
    params(("id" = i64, Path)),
    responses((status = 200, body = BackfillDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn cancel(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<Json<BackfillDto>> {
    load(&st, &c, id).await?;
    let job = st
        .store
        .cancel_backfill(id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("backfill job {id} not found")))?;
    Ok(Json(job.into()))
}

/// Resume a failed or cancelled job from where it stopped.
#[utoipa::path(
    post, path = "/v1/backfills/{id}/retry", tag = "backfills",
    params(("id" = i64, Path)),
    responses(
        (status = 200, body = BackfillDto),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn retry(
    State(st): State<AppState>,
    c: Caller,
    Path(id): Path<i64>,
) -> ApiResult<Json<BackfillDto>> {
    let job = load(&st, &c, id).await?;
    if !matches!(
        job.status,
        tide_store::JobStatus::Failed | tide_store::JobStatus::Cancelled
    ) {
        return Err(ApiError::BadRequest(format!(
            "job is {}; only failed or cancelled jobs can be retried",
            job.status.as_str()
        )));
    }
    let job = st
        .store
        .retry_backfill(id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("backfill job {id} not found")))?;
    Ok(Json(job.into()))
}
