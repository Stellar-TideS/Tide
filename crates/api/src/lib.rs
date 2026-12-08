//! HTTP API: contract registration, event queries, a live SSE stream and the OpenAPI document.

pub mod backfills;
mod contracts;
mod error;
mod events;
mod extract;
pub mod models;
pub mod tenancy;
pub mod webhooks;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{MatchedPath, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgListener;
use tide_core::Network;
use tide_store::{NOTIFY_CHANNEL, Store};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub use error::{ApiError, ErrorBody};

use crate::models::{BackfillCounts, Health, NetworkHealth, WebhookQueue};

/// Shared handler state.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    /// Network names from Postgres NOTIFY; wakes live streams.
    pub notify: broadcast::Sender<Network>,
    /// Ends live streams on shutdown.
    pub shutdown: CancellationToken,
    /// Stream re-query interval when no notification arrives.
    pub stream_poll: Duration,
    /// SHA-256 of accepted bearer tokens (single-tenant mode); empty disables auth.
    token_hashes: Arc<Vec<[u8; 32]>>,
    /// Tenant API keys, quotas, rate limits and metering instead of static tokens.
    pub multi_tenant: bool,
    pub tenancy: Arc<tenancy::Tenancy>,
    /// Encrypts webhook secrets; webhooks are unavailable without it.
    pub secrets: Option<tide_webhooks::SecretBox>,
    /// Refuse webhook URLs on private addresses.
    pub block_private: bool,
}

pub struct ApiConfig {
    /// Accepted bearer tokens. Empty disables authentication.
    pub tokens: Vec<String>,
    pub stream_poll: Duration,
    pub secrets: Option<tide_webhooks::SecretBox>,
    pub block_private: bool,
    pub multi_tenant: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            tokens: Vec::new(),
            stream_poll: Duration::from_secs(5),
            secrets: None,
            block_private: false,
            multi_tenant: false,
        }
    }
}

impl AppState {
    pub fn new(store: Arc<Store>, cfg: &ApiConfig, shutdown: CancellationToken) -> Self {
        let (notify, _) = broadcast::channel(256);
        Self {
            store,
            notify,
            shutdown,
            stream_poll: cfg.stream_poll,
            token_hashes: Arc::new(cfg.tokens.iter().map(|t| sha256(t.as_bytes())).collect()),
            secrets: cfg.secrets.clone(),
            block_private: cfg.block_private,
            multi_tenant: cfg.multi_tenant,
            tenancy: Arc::default(),
        }
    }
}

pub(crate) fn sha256(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Tide",
        description = "Soroban event indexer: registered contracts, decoded events and live streams."
    ),
    paths(health),
    modifiers(&BearerAuth),
    tags(
        (name = "contracts", description = "Contract registration and specs"),
        (name = "events", description = "Event queries and live streams"),
        (name = "webhooks", description = "Webhook subscriptions, delivery log and replay"),
        (name = "backfills", description = "Backfill jobs: past events from the data lake"),
        (name = "account", description = "The caller's tenant: plan, usage and API keys"),
        (name = "system", description = "Health"),
    )
)]
struct ApiDoc;

struct BearerAuth;

impl Modify for BearerAuth {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "bearer",
            SecurityScheme::Http(HttpBuilder::new().scheme(HttpAuthScheme::Bearer).build()),
        );
    }
}

/// Routes under `/v1` plus the OpenAPI document they describe.
fn api_routes() -> (axum::Router<AppState>, utoipa::openapi::OpenApi) {
    OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(contracts::register, contracts::list))
        .routes(routes!(contracts::get, contracts::remove))
        .routes(routes!(contracts::spec))
        .routes(routes!(contracts::wasm_spec))
        .routes(routes!(events::list))
        .routes(routes!(events::stream))
        .routes(routes!(webhooks::create, webhooks::list))
        .routes(routes!(webhooks::get, webhooks::update, webhooks::remove))
        .routes(routes!(webhooks::deliveries))
        .routes(routes!(webhooks::dead_letters))
        .routes(routes!(webhooks::replay_dead))
        .routes(routes!(webhooks::replay))
        .routes(routes!(backfills::create, backfills::list))
        .routes(routes!(backfills::get, backfills::cancel))
        .routes(routes!(backfills::retry))
        .routes(routes!(tenancy::account))
        .routes(routes!(tenancy::usage))
        .routes(routes!(tenancy::list_keys, tenancy::create_key))
        .routes(routes!(tenancy::revoke_key))
        .split_for_parts()
}

/// The OpenAPI document.
pub fn openapi() -> utoipa::openapi::OpenApi {
    api_routes().1
}

/// The full application router.
pub fn router(state: AppState) -> axum::Router {
    let (api, doc) = api_routes();
    let api = api.layer(middleware::from_fn_with_state(state.clone(), tenancy::auth));
    let doc = Arc::new(doc);
    axum::Router::new()
        .merge(api)
        .route("/health", get(health))
        .route(
            "/openapi.json",
            get(move || {
                let doc = doc.clone();
                async move { Json(doc.as_ref().clone()) }
            }),
        )
        .layer(middleware::from_fn(track))
        .with_state(state)
}

/// Request metrics, labelled by route template.
async fn track(req: Request, next: Next) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_owned(), |p| p.as_str().to_owned());
    let method = req.method().to_string();
    let start = Instant::now();
    let res = next.run(req).await;
    let status = res.status().as_u16().to_string();
    metrics::counter!("tide_http_requests_total", "method" => method.clone(), "route" => route.clone(), "status" => status)
        .increment(1);
    metrics::histogram!("tide_http_request_seconds", "method" => method, "route" => route)
        .record(start.elapsed().as_secs_f64());
    res
}

pub fn describe_metrics() {
    metrics::describe_counter!(
        "tide_http_requests_total",
        "HTTP requests by route and status."
    );
    metrics::describe_histogram!(
        "tide_http_request_seconds",
        "HTTP time to response headers, by route (streams count until headers)."
    );
}

/// Liveness plus database reachability and per-network ingest position.
#[utoipa::path(
    get, path = "/health", tag = "system",
    responses((status = 200, body = Health), (status = 503, body = Health))
)]
async fn health(State(st): State<AppState>) -> Response {
    let cursors = st.store.cursors().await;
    let queue = st.store.queue_depth().await;
    let jobs = st.store.backfill_counts().await;
    let database = cursors.is_ok() && queue.is_ok() && jobs.is_ok();
    let queue = queue.unwrap_or_default();
    let jobs = jobs.unwrap_or_default();
    let now = chrono::Utc::now();
    let networks = cursors
        .unwrap_or_default()
        .into_iter()
        .map(|(n, c)| NetworkHealth {
            network: n.to_string(),
            ledger: c.ledger,
            close_time: c.close_time,
            lag_seconds: (now - c.close_time).num_milliseconds() as f64 / 1000.0,
        })
        .collect();
    let body = Health {
        status: if database { "ok" } else { "degraded" }.into(),
        database,
        networks,
        webhook_queue: WebhookQueue {
            pending: queue.pending,
            dead: queue.dead,
        },
        backfill_jobs: BackfillCounts {
            pending: jobs.pending,
            running: jobs.running,
            failed: jobs.failed,
        },
    };
    let code = if database {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(body)).into_response()
}

/// Forwards Postgres notifications to live streams until cancelled.
/// Streams also poll, so a dropped connection delays events but loses none.
pub async fn listen(state: AppState) {
    let mut backoff = Duration::from_millis(500);
    while !state.shutdown.is_cancelled() {
        match listen_once(&state).await {
            Ok(()) => return,
            Err(e) => {
                warn!(error = %e, "event listener failed; reconnecting");
                tokio::select! {
                    () = state.shutdown.cancelled() => return,
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

async fn listen_once(state: &AppState) -> Result<(), sqlx::Error> {
    let mut l = PgListener::connect_with(state.store.pool()).await?;
    l.listen(NOTIFY_CHANNEL).await?;
    info!("listening for new events");
    loop {
        tokio::select! {
            () = state.shutdown.cancelled() => return Ok(()),
            n = l.recv() => {
                if let Ok(network) = n?.payload().parse::<Network>() {
                    // No receivers is fine.
                    let _ = state.notify.send(network);
                }
            }
        }
    }
}

/// Serves the API on `listener` until `shutdown` is cancelled.
pub async fn serve(listener: tokio::net::TcpListener, state: AppState) -> std::io::Result<()> {
    let shutdown = state.shutdown.clone();
    let listener_task = tokio::spawn(listen(state.clone()));
    let meter = state.clone();
    let meter_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                () = meter.shutdown.cancelled() => break,
                () = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
            meter.tenancy.flush(&meter.store).await;
        }
        meter.tenancy.flush(&meter.store).await;
    });
    let app = router(state);
    let r = axum::serve(listener, app)
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await;
    listener_task.abort();
    let _ = meter_task.await;
    r
}
