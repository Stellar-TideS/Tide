//! Decodes events emitted by real soroban-sdk contracts (see testdata/contracts).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use serde::Deserialize;
use serde_json::{Value, json};
use stellar_xdr::{ContractEvent, ContractEventBody, Limits, ReadXdr, ScVal};
use tide_decode::{ContractSpec, DecodeMode, decode};

const V1: &[u8] = include_bytes!("data/events_v1.wasm");
const V2: &[u8] = include_bytes!("data/events_v2.wasm");

#[derive(Deserialize)]
struct Fixture {
    from: String,
    to: String,
    v1_events: Vec<String>,
    v2_events: Vec<String>,
}

fn fixture() -> (Fixture, Vec<ContractEvent>, Vec<ContractEvent>) {
    let f: Fixture = serde_json::from_str(include_str!("data/events.json")).unwrap();
    let parse = |v: &[String]| {
        v.iter()
            .map(|s| ContractEvent::from_xdr_base64(s, Limits::none()).unwrap())
            .collect::<Vec<_>>()
    };
    let (v1, v2) = (parse(&f.v1_events), parse(&f.v2_events));
    (f, v1, v2)
}

#[test]
fn v1_events_decode_with_v1_spec() {
    let (f, events, _) = fixture();
    let spec = ContractSpec::from_wasm(V1).unwrap();
    assert!(spec.has_events());
    let d: Vec<_> = events.iter().map(|e| decode(e, Some(&spec))).collect();
    let modes: Vec<_> = d.iter().map(|d| d.mode).collect();
    assert_eq!(
        modes,
        [
            DecodeMode::Spec,
            DecodeMode::Spec,
            DecodeMode::Spec,
            DecodeMode::Spec,
            DecodeMode::Token,
            DecodeMode::Generic
        ]
    );

    assert_eq!(d[0].spec_event.as_deref(), Some("Transfer"));
    assert_eq!(
        d[0].fields,
        Some(json!({ "from": f.from, "to": f.to, "amount": "1000", "memo": null }))
    );
    assert_eq!(
        d[1].fields,
        Some(json!({ "from": f.from, "to": f.to, "amount": "-1000", "memo": "refund" }))
    );

    assert_eq!(d[2].spec_event.as_deref(), Some("ConfigSet"));
    assert_eq!(d[2].topics, json!(["cfg", "set", 3]));
    assert_eq!(
        d[2].fields,
        Some(json!({
            "version": 3,
            "settings": {
                "owner": f.from,
                "tier": "Gold",
                "action": { "Route": [f.to, 9] },
                "cap": u128::MAX.to_string(),
                "delta": i128::MIN.to_string(),
                "big": "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                "salt": "01020304",
                "note": null,
                "tags": ["x", "y"],
                "weights": { "a": 1, "b": 2 },
                "origin": [-1, 2],
                "at": u64::MAX.to_string()
            }
        }))
    );

    assert_eq!(d[3].spec_event.as_deref(), Some("Pair"));
    assert_eq!(d[3].fields, Some(json!({ "a": "-5", "b": "dead" })));

    // Published without a spec but shaped like a SEP-41 mint.
    assert_eq!(d[4].fields, Some(json!({ "to": f.to, "amount": "1000" })));
    // Neither in the spec nor a token event.
    assert_eq!(d[5].fields, None);
    assert_eq!(d[5].data, json!(7));
}

#[test]
fn v2_event_needs_the_v2_spec() {
    let (f, _, events) = fixture();
    let v2 = ContractSpec::from_wasm(V2).unwrap();
    let got = decode(&events[0], Some(&v2));
    assert_eq!(got.mode, DecodeMode::Spec);
    assert_eq!(got.spec_event.as_deref(), Some("TransferV2"));
    assert_eq!(
        got.fields,
        Some(json!({ "from": f.from, "to": f.to, "amount": "1000", "fee": 25 }))
    );

    // The stale v1 spec must not claim it: the extra `fee` field doesn't fit.
    let v1 = ContractSpec::from_wasm(V1).unwrap();
    assert_eq!(decode(&events[0], Some(&v1)).mode, DecodeMode::Generic);
}

#[test]
fn sparse_map_events_decode_missing_void_fields_as_null() {
    let (f, events, _) = fixture();
    let spec = ContractSpec::from_wasm(V1).unwrap();
    // Drop the void `memo` entry, as SDK v28+ does when publishing.
    let mut sparse = events[0].clone();
    let ContractEventBody::V0(body) = &mut sparse.body;
    let ScVal::Map(Some(m)) = &mut body.data else {
        panic!("expected map data")
    };
    let kept: Vec<_> = m
        .iter()
        .filter(|e| !matches!(&e.val, ScVal::Void))
        .cloned()
        .collect();
    m.0 = kept.try_into().unwrap();
    let got = decode(&sparse, Some(&spec));
    assert_eq!(
        got.fields,
        Some(json!({ "from": f.from, "to": f.to, "amount": "1000", "memo": null }))
    );

    // A missing non-optional field is not a match.
    let mut broken = events[0].clone();
    let ContractEventBody::V0(body) = &mut broken.body;
    let ScVal::Map(Some(m)) = &mut body.data else {
        panic!("expected map data")
    };
    let kept: Vec<_> = m.iter().skip(1).cloned().collect(); // drops "amount"
    m.0 = kept.try_into().unwrap();
    assert_ne!(decode(&broken, Some(&spec)).mode, DecodeMode::Spec);
}

#[test]
fn spec_round_trips_and_renders() {
    let spec = ContractSpec::from_wasm(V1).unwrap();
    let again = ContractSpec::from_xdr(&spec.to_xdr().unwrap()).unwrap();
    assert_eq!(spec.entries(), again.entries());
    let rendered = spec.to_json();
    let text = rendered.to_string();
    assert!(text.contains("Transfer") && text.contains("Settings"));
    assert!(matches!(rendered, Value::Array(_)));
    // A wasm without a spec section is an empty spec, not an error.
    let empty = ContractSpec::from_wasm(b"\0asm\x01\0\0\0").unwrap();
    assert!(!empty.has_events());
}
