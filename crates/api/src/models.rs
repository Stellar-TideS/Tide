//! Request and response bodies.

use base64::Engine;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tide_core::{Executable, Network};
use tide_store::{StoredEvent, WatchedContract};
use utoipa::ToSchema;

/// A decoded contract event.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct EventDto {
    /// `ledger-tx-event`; unique within the network, ordered, and usable as a cursor.
    pub id: String,
    pub network: String,
    pub ledger: u32,
    pub close_time: DateTime<Utc>,
    /// Hex transaction hash.
    pub tx_hash: String,
    pub tx_index: u32,
    pub event_index: u32,
    pub op_index: Option<u32>,
    /// `before_all_txs`, `operation`, `after_tx` or `after_all_txs`.
    pub stage: String,
    pub tx_successful: bool,
    pub contract_id: String,
    /// `contract` or `system`.
    #[serde(rename = "type")]
    pub event_type: String,
    /// First topic when it is a symbol or string.
    pub name: Option<String>,
    /// Spec event type name when decoded from the contract spec.
    pub spec_event: Option<String>,
    /// `spec`, `token` or `generic`.
    pub decode_mode: String,
    /// Hex wasm hash the event was decoded with.
    pub wasm_hash: Option<String>,
    /// Topics in generic JSON form.
    #[schema(value_type = Vec<Object>)]
    pub topics: Value,
    /// Data in generic JSON form.
    #[schema(value_type = Object)]
    pub data: Value,
    /// Named, typed parameters (spec or token decoding).
    #[schema(value_type = Option<Object>)]
    pub fields: Option<Value>,
    /// Base64 `ContractEvent` XDR, when `include_xdr=true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub xdr: Option<String>,
}

impl From<StoredEvent> for EventDto {
    fn from(e: StoredEvent) -> Self {
        Self {
            id: e.position().to_string(),
            network: e.network.to_string(),
            ledger: e.ledger,
            close_time: e.close_time,
            tx_hash: e.tx_hash,
            tx_index: e.tx_index,
            event_index: e.event_index,
            op_index: e.op_index,
            stage: e.stage,
            tx_successful: e.tx_successful,
            contract_id: e.contract_id,
            event_type: e.event_type,
            name: e.name,
            spec_event: e.spec_event,
            decode_mode: e.decode_mode,
            wasm_hash: e.wasm_hash,
            topics: e.topics,
            data: e.data,
            fields: e.fields,
            xdr: e
                .event_xdr
                .map(|x| base64::engine::general_purpose::STANDARD.encode(x)),
        }
    }
}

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
}

impl ContractDto {
    pub fn new(network: Network, w: &WatchedContract) -> Self {
        Self {
            network: network.to_string(),
            contract_id: w.contract.to_string(),
            executable: w.executable.as_ref().map(ExecutableDto::from),
            executable_ledger: w.executable_ledger,
            topic_filters: serde_json::to_value(&w.topic_filters).unwrap_or(Value::Null),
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
}
