//! Turns Soroban contract events into JSON.
//!
//! Phase (a) provides the generic decoder only; spec-based decoding builds on it.

pub mod scval;

use serde_json::Value;
use stellar_xdr::{ContractEvent, ContractEventBody};

/// How an event's JSON was produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeMode {
    /// Spec-free `ScVal` conversion.
    Generic,
}

impl DecodeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            DecodeMode::Generic => "generic",
        }
    }
}

/// A decoded event body.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedEvent {
    /// First topic when it is a symbol or string; conventionally the event name.
    pub name: Option<String>,
    pub topics: Value,
    pub data: Value,
    pub mode: DecodeMode,
}

/// Decodes an event without a contract spec.
pub fn decode_generic(event: &ContractEvent) -> DecodedEvent {
    let ContractEventBody::V0(body) = &event.body;
    DecodedEvent {
        name: body.topics.first().and_then(scval::as_text),
        topics: Value::Array(body.topics.iter().map(scval::to_json).collect()),
        data: scval::to_json(&body.data),
        mode: DecodeMode::Generic,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use stellar_xdr::{
        ContractEventType, ContractEventV0, ContractId, ExtensionPoint, Hash, Int128Parts, ScVal,
    };

    #[test]
    fn decodes_transfer_shape() {
        let ev = ContractEvent {
            ext: ExtensionPoint::V0,
            contract_id: Some(ContractId(Hash([1; 32]))),
            type_: ContractEventType::Contract,
            body: ContractEventBody::V0(ContractEventV0 {
                topics: vec![ScVal::Symbol("transfer".try_into().unwrap())]
                    .try_into()
                    .unwrap(),
                data: ScVal::I128(Int128Parts { hi: 0, lo: 100 }),
            }),
        };
        let d = decode_generic(&ev);
        assert_eq!(d.name.as_deref(), Some("transfer"));
        assert_eq!(d.topics, json!(["transfer"]));
        assert_eq!(d.data, json!("100"));
    }
}
