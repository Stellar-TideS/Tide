//! The public JSON form of an event, shared by the API, streams and webhooks.

use base64::Engine;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::StoredEvent;

/// A decoded contract event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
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
    #[cfg_attr(feature = "openapi", schema(value_type = Vec<Object>))]
    pub topics: Value,
    /// Data in generic JSON form.
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub data: Value,
    /// Named, typed parameters (spec or token decoding).
    #[cfg_attr(feature = "openapi", schema(value_type = Option<Object>))]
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
