//! Request and response bodies.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tide_core::{Executable, Network};
pub use tide_store::EventDto;
use tide_store::WatchedContract;
use utoipa::ToSchema;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct EventPage {
    pub events: Vec<EventDto>,
    /// Pass as `cursor` to get the next page; absent on the last page.
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ExecutableDto {
    /// `wasm`, `stellar_asset`, `external_ref` or `missing`.
    pub kind: String,
    pub wasm_hash: Option<String>,
    /// CAP-85 owner contract, for `external_ref`.
    pub external_owner: Option<String>,
    pub external_tag: Option<String>,
}

impl From<&Executable> for ExecutableDto {
    fn from(e: &Executable) -> Self {
        let (owner, tag) = match e {
            Executable::ExternalRef { owner, tag, .. } => (Some(owner.clone()), Some(tag.clone())),
            _ => (None, None),
        };
        Self {
            kind: e.kind().to_owned(),
            wasm_hash: e.wasm_hash().map(hex::encode),
            external_owner: owner,
            external_tag: tag,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ContractDto {
    pub network: String,
    pub contract_id: String,
    /// `null` until the ingester resolves it.
    pub executable: Option<ExecutableDto>,
    pub executable_ledger: Option<u32>,
    /// Topic filters; empty means every event is indexed.
    #[schema(value_type = Vec<Vec<Object>>)]
    pub topic_filters: Value,
    /// Backfill job queued by this registration (`start_ledger`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill_job: Option<i64>,
}

impl ContractDto {
    pub fn new(network: Network, w: &WatchedContract) -> Self {
        Self {
            network: network.to_string(),
            contract_id: w.contract.to_string(),
            executable: w.executable.as_ref().map(ExecutableDto::from),
            executable_ledger: w.executable_ledger,
            topic_filters: serde_json::to_value(&w.topic_filters).unwrap_or(Value::Null),
            backfill_job: None,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct RegisterContract {
    /// `mainnet`, `testnet` or `local`.
    pub network: String,
    /// `C...` contract address.
    pub contract_id: String,
    /// Index only events matching one of these filters (Stellar RPC `getEvents` semantics):
    /// each segment is a topic in generic JSON form, `"*"` matches one topic, a trailing
    /// `"**"` matches the rest. Omit or pass `[]` to index every event.
    #[serde(default)]
    #[schema(value_type = Vec<Vec<Object>>)]
    pub topic_filters: Vec<tide_core::TopicFilter>,
    /// Also index past events from this ledger on: queues a backfill job that ends just
    /// before the first ledger live ingestion reads for the contract.
    pub start_ledger: Option<u32>,
    /// Send the backfilled events to webhooks too. Default false.
    #[serde(default)]
    pub backfill_webhooks: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ExecutableChangeDto {
    pub ledger: u32,
    #[serde(flatten)]
    pub executable: ExecutableDto,
    /// `rpc` (read from current state) or `ledger` (seen in ledger metadata).
    pub source: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ContractSpecDto {
    pub network: String,
    pub contract_id: String,
    pub executable: Option<ExecutableDto>,
    /// Spec entries as JSON; `null` without wasm or when the spec is unavailable.
    #[schema(value_type = Option<Vec<Object>>)]
    pub spec: Option<Value>,
    /// Event names the spec declares.
    pub events: Vec<String>,
    pub history: Vec<ExecutableChangeDto>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WasmSpecDto {
    pub wasm_hash: String,
    #[schema(value_type = Vec<Object>)]
    pub spec: Value,
    pub events: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NetworkHealth {
    pub network: String,
    pub ledger: u32,
    pub close_time: DateTime<Utc>,
    /// Seconds since the last committed ledger closed.
    pub lag_seconds: f64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Health {
    /// `ok` or `degraded`.
    pub status: String,
    pub database: bool,
    pub networks: Vec<NetworkHealth>,
    pub webhook_queue: WebhookQueue,
    pub backfill_jobs: BackfillCounts,
}

#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct BackfillCounts {
    pub pending: i64,
    pub running: i64,
    pub failed: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WebhookQueue {
    /// Deliveries waiting to be sent, across all subscriptions.
    pub pending: i64,
    /// Dead-lettered deliveries awaiting replay.
    pub dead: i64,
}
