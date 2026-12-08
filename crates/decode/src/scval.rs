//! Generic, spec-free conversion of `ScVal` to JSON.
//!
//! Integers wider than 32 bits are strings so JSON consumers never lose precision.
//! Bytes are lowercase hex. Maps keyed only by symbols or strings become objects;
//! any other map becomes an array of `{"key", "value"}` pairs to keep key types.

use serde_json::{Map, Value, json};
use stellar_xdr::{ContractExecutable, ScContractInstance, ScError, ScMap, ScVal};

/// Converts a value to JSON without type information.
pub fn to_json(v: &ScVal) -> Value {
    match v {
        ScVal::Bool(b) => Value::Bool(*b),
        ScVal::Void => Value::Null,
        ScVal::Error(e) => error_json(e),
        ScVal::U32(n) => json!(n),
        ScVal::I32(n) => json!(n),
        ScVal::U64(n) => Value::String(n.to_string()),
        ScVal::I64(n) => Value::String(n.to_string()),
        ScVal::Timepoint(t) => Value::String(t.0.to_string()),
        ScVal::Duration(d) => Value::String(d.0.to_string()),
        ScVal::U128(p) => Value::String(p.to_string()),
        ScVal::I128(p) => Value::String(p.to_string()),
        ScVal::U256(p) => Value::String(p.to_string()),
        ScVal::I256(p) => Value::String(p.to_string()),
        ScVal::Bytes(b) => Value::String(hex::encode(b.as_slice())),
        ScVal::String(s) => Value::String(String::from_utf8_lossy(s.as_slice()).into_owned()),
        ScVal::Symbol(s) => Value::String(String::from_utf8_lossy(s.as_slice()).into_owned()),
        ScVal::Vec(items) => Value::Array(
            items
                .as_ref()
                .map(|v| v.iter().map(to_json).collect())
                .unwrap_or_default(),
        ),
        ScVal::Map(m) => m.as_ref().map(map_json).unwrap_or_else(|| json!({})),
        ScVal::Address(a) => Value::String(a.to_string()),
        ScVal::ContractInstance(i) => instance_json(i),
        ScVal::LedgerKeyContractInstance => json!({ "ledger_key_contract_instance": null }),
        ScVal::LedgerKeyNonce(n) => json!({ "nonce": n.nonce.to_string() }),
        ScVal::ExecutableTag(s) => {
            json!({ "executable_tag": String::from_utf8_lossy(s.as_slice()) })
        }
    }
}

/// Returns the text of a symbol or string value.
pub fn as_text(v: &ScVal) -> Option<String> {
    match v {
        ScVal::Symbol(s) => Some(String::from_utf8_lossy(s.as_slice()).into_owned()),
        ScVal::String(s) => Some(String::from_utf8_lossy(s.as_slice()).into_owned()),
        _ => None,
    }
}

fn map_json(m: &ScMap) -> Value {
    let all_text_keys = m.iter().all(|e| as_text(&e.key).is_some());
    if all_text_keys {
        let mut out = Map::with_capacity(m.len());
        for e in m.iter() {
            if let Some(k) = as_text(&e.key) {
                out.insert(k, to_json(&e.val));
            }
        }
        // Symbol and string keys can collide on the same text; fall back if they did.
        if out.len() == m.len() {
            return Value::Object(out);
        }
    }
    Value::Array(
        m.iter()
            .map(|e| json!({ "key": to_json(&e.key), "value": to_json(&e.val) }))
            .collect(),
    )
}

fn error_json(e: &ScError) -> Value {
    let detail = match e {
        ScError::Contract(code) => json!(code),
        ScError::WasmVm(c)
        | ScError::Context(c)
        | ScError::Storage(c)
        | ScError::Object(c)
        | ScError::Crypto(c)
        | ScError::Events(c)
        | ScError::Budget(c)
        | ScError::Value(c)
        | ScError::Auth(c) => json!(c.name()),
    };
    json!({ "error": { "type": e.name(), "code": detail } })
}

fn instance_json(i: &ScContractInstance) -> Value {
    let executable = match &i.executable {
        ContractExecutable::Wasm(h) => json!({ "wasm": hex::encode(h.0) }),
        ContractExecutable::StellarAsset => json!("stellar_asset"),
        ContractExecutable::ExternalRef(_) => json!("external_ref"),
    };
    let storage = i.storage.as_ref().map(map_json).unwrap_or(Value::Null);
    json!({ "contract_instance": { "executable": executable, "storage": storage } })
}

#[cfg(test)]
mod tests {
    use super::*;
    use stellar_xdr::{
        Int128Parts, Int256Parts, ScAddress, ScBytes, ScMapEntry, ScSymbol, ScVec, UInt128Parts,
        UInt256Parts,
    };

    fn sym(s: &str) -> ScVal {
        ScVal::Symbol(ScSymbol(s.try_into().unwrap()))
    }

    #[test]
    fn big_integers_are_exact_strings() {
        let i128_min = ScVal::I128(Int128Parts {
            hi: i64::MIN,
            lo: 0,
        });
        assert_eq!(to_json(&i128_min), json!(i128::MIN.to_string()));

        let neg_one = ScVal::I128(Int128Parts {
            hi: -1,
            lo: u64::MAX,
        });
        assert_eq!(to_json(&neg_one), json!("-1"));

        let u128_max = ScVal::U128(UInt128Parts {
            hi: u64::MAX,
            lo: u64::MAX,
        });
        assert_eq!(to_json(&u128_max), json!(u128::MAX.to_string()));

        let u256_max = ScVal::U256(UInt256Parts {
            hi_hi: u64::MAX,
            hi_lo: u64::MAX,
            lo_hi: u64::MAX,
            lo_lo: u64::MAX,
        });
        assert_eq!(
            to_json(&u256_max),
            json!("115792089237316195423570985008687907853269984665640564039457584007913129639935")
        );

        let i256_neg = ScVal::I256(Int256Parts {
            hi_hi: -1,
            hi_lo: u64::MAX,
            lo_hi: u64::MAX,
            lo_lo: u64::MAX - 1,
        });
        assert_eq!(to_json(&i256_neg), json!("-2"));

        assert_eq!(
            to_json(&ScVal::U64(u64::MAX)),
            json!("18446744073709551615")
        );
        assert_eq!(
            to_json(&ScVal::I64(i64::MIN)),
            json!("-9223372036854775808")
        );
        assert_eq!(to_json(&ScVal::U32(7)), json!(7));
    }

    #[test]
    fn addresses_and_bytes() {
        let c = ScVal::Address(ScAddress::Contract(stellar_xdr::ContractId(
            stellar_xdr::Hash([0; 32]),
        )));
        assert_eq!(
            to_json(&c),
            json!("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4")
        );
        let b = ScVal::Bytes(ScBytes(vec![0xde, 0xad].try_into().unwrap()));
        assert_eq!(to_json(&b), json!("dead"));
    }

    #[test]
    fn maps_with_symbol_keys_become_objects() {
        let m = ScVal::Map(Some(stellar_xdr::ScMap(
            vec![
                ScMapEntry {
                    key: sym("amount"),
                    val: ScVal::I128(Int128Parts { hi: 0, lo: 5 }),
                },
                ScMapEntry {
                    key: sym("nested"),
                    val: ScVal::Vec(Some(ScVec(vec![ScVal::Bool(true)].try_into().unwrap()))),
                },
            ]
            .try_into()
            .unwrap(),
        )));
        assert_eq!(to_json(&m), json!({ "amount": "5", "nested": [true] }));
    }

    #[test]
    fn maps_with_other_keys_keep_pairs() {
        let m = ScVal::Map(Some(stellar_xdr::ScMap(
            vec![ScMapEntry {
                key: ScVal::U32(1),
                val: sym("x"),
            }]
            .try_into()
            .unwrap(),
        )));
        assert_eq!(to_json(&m), json!([{ "key": 1, "value": "x" }]));
    }

    #[test]
    fn errors_are_tagged() {
        let e = ScVal::Error(ScError::Contract(42));
        assert_eq!(
            to_json(&e),
            json!({ "error": { "type": "Contract", "code": 42 } })
        );
    }
}
