//! Event queries and the live event stream.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use chrono::{DateTime, Utc};
use futures::Stream;
use serde::Deserialize;
use serde_json::Value;
use tide_core::{EventPosition, MAX_TOPICS, Network};
use tide_store::{EventQuery, Order, Store, StoredEvent};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use utoipa::{IntoParams, ToSchema};

use crate::AppState;
use crate::contracts::{parse_contract, parse_network};
use crate::error::{ApiError, ApiResult, ErrorBody};
use crate::extract::ApiQuery;
use crate::models::{EventDto, EventPage};
use crate::tenancy::Caller;

pub const DEFAULT_LIMIT: u32 = 100;
pub const MAX_LIMIT: u32 = 1000;
/// Events fetched per query while streaming.
const STREAM_BATCH: u32 = 500;

#[derive(Debug, Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum OrderParam {
    #[default]
    Asc,
    Desc,
}

/// Filters shared by the query and the stream.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct EventFilter {
    /// `mainnet`, `testnet` or `local`.
    pub network: String,
    /// Contract address (`C...`).
    pub contract: Option<String>,
    /// First topic text, e.g. `transfer`.
    pub name: Option<String>,
    /// Exact match on topic 0, in generic JSON form. Plain text matches a string or
    /// symbol; JSON values (`3`, `true`, `"3"`) match as JSON.
    pub topic0: Option<String>,
    /// Exact match on topic 1; see `topic0`.
    pub topic1: Option<String>,
    /// Exact match on topic 2; see `topic0`.
    pub topic2: Option<String>,
    /// Exact match on topic 3; see `topic0`.
    pub topic3: Option<String>,
    /// Include base64 `ContractEvent` XDR in each event.
    #[serde(default)]
    pub include_xdr: bool,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PageParams {
    /// First ledger, inclusive.
    pub from_ledger: Option<u32>,
    /// Last ledger, inclusive.
    pub to_ledger: Option<u32>,
    /// Earliest ledger close time, inclusive (RFC 3339).
    pub from_time: Option<DateTime<Utc>>,
    /// Latest ledger close time, inclusive (RFC 3339).
    pub to_time: Option<DateTime<Utc>>,
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
    /// `asc` (oldest first, default) or `desc`.
    #[param(inline)]
    pub order: Option<OrderParam>,
    /// Page size, 1 to 1000 (default 100).
    pub limit: Option<u32>,
}

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct StreamParams {
    /// Resume after this event id. The `Last-Event-ID` header takes precedence.
    /// Without either, the stream starts with events stored after connecting.
    pub after: Option<String>,
}

fn topic_value(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_owned()))
}

fn parse_position(s: &str) -> ApiResult<EventPosition> {
    s.parse()
        .map_err(|e: tide_core::InvalidEventPosition| ApiError::BadRequest(e.to_string()))
}

/// The query for a caller: quota checked, limited to the tenant's contracts in
/// multi-tenant mode, and to its retention window.
async fn base_query(st: &AppState, c: &Caller, f: &EventFilter) -> ApiResult<EventQuery> {
    c.check_event_quota(&st.store).await?;
    let mut q = EventQuery::new(parse_network(&f.network)?);
    q.contract = f.contract.as_deref().map(parse_contract).transpose()?;
    if c.scoped {
        let mine: Vec<_> = st
            .store
            .tenant_contracts(c.id(), Some(q.network))
            .await?
            .into_iter()
            .map(|(_, w)| w.contract)
            .collect();
        if let Some(want) = &q.contract
            && !mine.contains(want)
        {
            return Err(ApiError::NotFound(format!(
                "{want} is not registered on {}",
                q.network
            )));
        }
        q.contracts = Some(mine);
    }
    q.from_time = c.visible_from();
    q.name = f.name.clone();
    let topics = [&f.topic0, &f.topic1, &f.topic2, &f.topic3];
    let mut out: [Option<Value>; MAX_TOPICS] = Default::default();
    for (slot, t) in out.iter_mut().zip(topics) {
        *slot = t.as_deref().map(topic_value);
    }
    q.topics = out;
    q.include_xdr = f.include_xdr;
    Ok(q)
}

/// Query stored events with cursor pagination.
#[utoipa::path(
    get, path = "/v1/events", tag = "events",
    params(EventFilter, PageParams),
    responses(
        (status = 200, body = EventPage),
        (status = 400, body = ErrorBody),
        (status = 429, description = "Rate limited or monthly event quota reached", body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn list(
    State(st): State<AppState>,
    c: Caller,
    ApiQuery(filter): ApiQuery<EventFilter>,
    ApiQuery(page): ApiQuery<PageParams>,
) -> ApiResult<Json<EventPage>> {
    let mut q = base_query(&st, &c, &filter).await?;
    let limit = page.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    if let (Some(a), Some(b)) = (page.from_ledger, page.to_ledger)
        && a > b
    {
        return Err(ApiError::BadRequest(
            "from_ledger is after to_ledger".into(),
        ));
    }
    if let (Some(a), Some(b)) = (page.from_time, page.to_time)
        && a > b
    {
        return Err(ApiError::BadRequest("from_time is after to_time".into()));
    }
    q.from_ledger = page.from_ledger;
    q.to_ledger = page.to_ledger;
    q.from_time = q.from_time.max(page.from_time);
    q.to_time = page.to_time;
    q.after = page.cursor.as_deref().map(parse_position).transpose()?;
    q.order = match page.order.unwrap_or_default() {
        OrderParam::Asc => Order::Asc,
        OrderParam::Desc => Order::Desc,
    };
    // One extra row tells us whether another page exists.
    q.limit = limit + 1;
    let mut events = st.store.query_events(&q).await?;
    let more = events.len() > limit as usize;
    events.truncate(limit as usize);
    let next_cursor = if more {
        events.last().map(|e| e.position().to_string())
    } else {
        None
    };
    Ok(Json(EventPage {
        events: events.into_iter().map(EventDto::from).collect(),
        next_cursor,
    }))
}

/// Live events as Server-Sent Events, in order, with resume.
///
/// Each message has `event: event`, `id: <event id>` and the event JSON as data.
/// Reconnecting clients send `Last-Event-ID` and continue without gaps or repeats.
#[utoipa::path(
    get, path = "/v1/events/stream", tag = "events",
    params(EventFilter, StreamParams),
    responses(
        (status = 200, content_type = "text/event-stream", body = EventDto,
         description = "Stream of `event` messages whose data is an Event"),
        (status = 400, body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn stream(
    State(st): State<AppState>,
    c: Caller,
    headers: HeaderMap,
    ApiQuery(filter): ApiQuery<EventFilter>,
    ApiQuery(params): ApiQuery<StreamParams>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let mut query = base_query(&st, &c, &filter).await?;
    // Subscribe before choosing the start so nothing committed in between is missed.
    let rx = st.notify.subscribe();
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or(params.after);
    query.after = match resume {
        Some(id) => Some(parse_position(&id)?),
        None => st.store.latest_position(query.network).await?,
    };
    query.order = Order::Asc;
    query.limit = STREAM_BATCH;
    let live = Live {
        store: st.store.clone(),
        rx,
        query,
        buf: VecDeque::new(),
        cancel: st.shutdown.clone(),
        poll: st.stream_poll,
    };
    let stream = futures::stream::unfold(live, Live::next);
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

struct Live {
    store: Arc<Store>,
    rx: broadcast::Receiver<Network>,
    query: EventQuery,
    buf: VecDeque<StoredEvent>,
    cancel: CancellationToken,
    /// Re-query interval when no notification arrives (covers missed NOTIFYs).
    poll: Duration,
}

impl Live {
    async fn next(mut self) -> Option<(Result<Event, Infallible>, Self)> {
        loop {
            if self.cancel.is_cancelled() {
                return None;
            }
            if let Some(e) = self.buf.pop_front() {
                let id = e.position().to_string();
                let data = match serde_json::to_string(&EventDto::from(e)) {
                    Ok(d) => d,
                    Err(err) => {
                        warn!(error = %err, id, "cannot encode event");
                        continue;
                    }
                };
                return Some((Ok(Event::default().id(id).event("event").data(data)), self));
            }
            match self.store.query_events(&self.query).await {
                Ok(events) if !events.is_empty() => {
                    self.query.after = events.last().map(StoredEvent::position);
                    self.buf.extend(events);
                }
                Ok(_) => {
                    tokio::select! {
                        () = self.cancel.cancelled() => return None,
                        r = self.rx.recv() => {
                            if matches!(r, Err(broadcast::error::RecvError::Closed)) {
                                // Listener gone: fall back to polling.
                                tokio::time::sleep(self.poll).await;
                            }
                        }
                        () = tokio::time::sleep(self.poll) => {}
                    }
                }
                Err(e) => {
                    warn!(error = %e, "stream query failed; retrying");
                    tokio::select! {
                        () = self.cancel.cancelled() => return None,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn topic_values_parse_as_json_or_text() {
        assert_eq!(topic_value("transfer"), json!("transfer"));
        assert_eq!(topic_value("3"), json!(3));
        assert_eq!(topic_value("\"3\""), json!("3"));
        assert_eq!(topic_value("GABC"), json!("GABC"));
    }
}
