//! Turns Soroban contract events into JSON.
//!
//! Decoders run in order and the first match wins:
//! 1. the contract's spec event definitions (`#[contractevent]`, soroban-sdk 23+);
//! 2. the standard token event shapes (SEP-41, Stellar Asset Contract);
//! 3. generic `ScVal` conversion, which always succeeds.
//!
//! The generic `topics` and `data` are always produced, so consumers can rely on them.

pub mod scval;
pub mod spec;
pub mod token;

use serde_json::Value;
use stellar_xdr::{ContractEvent, ContractEventBody};

pub use spec::{ContractSpec, SpecError};

/// How an event's `fields` were produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeMode {
    Spec,
    Token,
    Generic,
}

impl DecodeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            DecodeMode::Spec => "spec",
            DecodeMode::Token => "token",
            DecodeMode::Generic => "generic",
        }
    }
}

/// A decoded event.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedEvent {
    /// First topic when it is a symbol or string; conventionally the event name.
    pub name: Option<String>,
    /// Spec event type name (e.g. `Transfer`) when decoded from the spec.
    pub spec_event: Option<String>,
    pub topics: Value,
    pub data: Value,
    /// Named, typed parameters; `None` for generic decoding.
    pub fields: Option<Value>,
    pub mode: DecodeMode,
}

/// Decodes an event without a contract spec.
pub fn decode_generic(event: &ContractEvent) -> DecodedEvent {
    let ContractEventBody::V0(body) = &event.body;
    DecodedEvent {
        name: body.topics.first().and_then(scval::as_text),
        spec_event: None,
        topics: Value::Array(body.topics.iter().map(scval::to_json).collect()),
        data: scval::to_json(&body.data),
        fields: None,
        mode: DecodeMode::Generic,
    }
}

/// Decodes an event with the best available decoder.
pub fn decode(event: &ContractEvent, spec: Option<&ContractSpec>) -> DecodedEvent {
    let mut d = decode_generic(event);
    let ContractEventBody::V0(body) = &event.body;
    if let Some((name, fields)) = spec.and_then(|s| s.decode_event(body)) {
        d.spec_event = Some(name);
        d.fields = Some(fields);
        d.mode = DecodeMode::Spec;
    } else if let Some(fields) = token::decode(body) {
        d.fields = Some(fields);
        d.mode = DecodeMode::Token;
    }
    d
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
        // One address topic is not a token transfer, so nothing beyond generic.
        assert_eq!(decode(&ev, None).mode, DecodeMode::Generic);
    }
}
