//! SEP-41 / Stellar Asset Contract token events, before and after CAP-67 (protocol 23).
//!
//! CAP-67 dropped the admin topic from `mint`, `clawback` and `set_authorized`, and lets
//! `transfer` and `mint` carry data `{amount, to_muxed_id}`. SAC events end with an asset
//! string topic (`native` or `CODE:ISSUER`). All shapes decode to the same field names.

use serde_json::{Map, Value};
use stellar_xdr::{ContractEventV0, ScVal};

use crate::scval::{as_text, to_json};

/// Decodes a standard token event into named fields, or `None` if the shape doesn't match.
pub fn decode(body: &ContractEventV0) -> Option<Value> {
    let (name, rest) = body.topics.split_first()?;
    let ScVal::Symbol(name) = name else {
        return None;
    };
    // Trailing SAC asset string.
    let (addrs, asset) = match rest.split_last() {
        Some((ScVal::String(_), init)) => (init, rest.last().and_then(as_text)),
        _ => (rest, None),
    };
    if !addrs.iter().all(|t| matches!(t, ScVal::Address(_))) {
        return None;
    }
    let a: Vec<Value> = addrs.iter().map(to_json).collect();
    let mut f = Map::new();
    match (name.as_slice(), a.as_slice()) {
        (b"transfer", [from, to]) => {
            f.insert("from".into(), from.clone());
            f.insert("to".into(), to.clone());
            amount_with_muxed(&body.data, &mut f)?;
        }
        (b"mint", [to]) => {
            f.insert("to".into(), to.clone());
            amount_with_muxed(&body.data, &mut f)?;
        }
        (b"mint", [admin, to]) => {
            f.insert("admin".into(), admin.clone());
            f.insert("to".into(), to.clone());
            amount_with_muxed(&body.data, &mut f)?;
        }
        (b"burn", [from]) => {
            f.insert("from".into(), from.clone());
            f.insert("amount".into(), i128_amount(&body.data)?);
        }
        (b"clawback", [from]) => {
            f.insert("from".into(), from.clone());
            f.insert("amount".into(), i128_amount(&body.data)?);
        }
        (b"clawback", [admin, from]) => {
            f.insert("admin".into(), admin.clone());
            f.insert("from".into(), from.clone());
            f.insert("amount".into(), i128_amount(&body.data)?);
        }
        (b"fee", [from]) => {
            // Positive when charged, negative when refunded.
            f.insert("from".into(), from.clone());
            f.insert("amount".into(), i128_amount(&body.data)?);
        }
        (b"approve", [from, spender]) => {
            let ScVal::Vec(Some(v)) = &body.data else {
                return None;
            };
            let [amount, ScVal::U32(exp)] = v.as_slice() else {
                return None;
            };
            f.insert("from".into(), from.clone());
            f.insert("spender".into(), spender.clone());
            f.insert("amount".into(), i128_amount(amount)?);
            f.insert("expiration_ledger".into(), Value::from(*exp));
        }
        (b"set_admin", [admin]) => {
            let ScVal::Address(_) = &body.data else {
                return None;
            };
            f.insert("admin".into(), admin.clone());
            f.insert("new_admin".into(), to_json(&body.data));
        }
        (b"set_authorized", [id]) => {
            set_authorized(&body.data, id, &mut f)?;
        }
        (b"set_authorized", [admin, id]) => {
            f.insert("admin".into(), admin.clone());
            set_authorized(&body.data, id, &mut f)?;
        }
        _ => return None,
    }
    if let Some(asset) = asset {
        f.insert("asset".into(), Value::String(asset));
    }
    Some(Value::Object(f))
}

fn i128_amount(v: &ScVal) -> Option<Value> {
    matches!(v, ScVal::I128(_)).then(|| to_json(v))
}

/// `amount` as a bare i128, or the CAP-67 map `{amount, to_muxed_id?}`.
fn amount_with_muxed(data: &ScVal, f: &mut Map<String, Value>) -> Option<()> {
    match data {
        ScVal::I128(_) => {
            f.insert("amount".into(), to_json(data));
        }
        ScVal::Map(Some(m)) => {
            let mut amount = None;
            for e in m.iter() {
                match (as_text(&e.key).as_deref(), &e.val) {
                    (Some("amount"), v @ ScVal::I128(_)) => amount = Some(to_json(v)),
                    (
                        Some("to_muxed_id"),
                        v @ (ScVal::U64(_) | ScVal::Bytes(_) | ScVal::String(_)),
                    ) => {
                        f.insert("to_muxed_id".into(), to_json(v));
                    }
                    _ => return None,
                }
            }
            f.insert("amount".into(), amount?);
        }
        _ => return None,
    }
    Some(())
}

fn set_authorized(data: &ScVal, id: &Value, f: &mut Map<String, Value>) -> Option<()> {
    let ScVal::Bool(b) = data else {
        return None;
    };
    f.insert("id".into(), id.clone());
    f.insert("authorized".into(), Value::Bool(*b));
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use stellar_xdr::{
        ContractId, Hash, Int128Parts, ScAddress, ScMap, ScMapEntry, ScString, ScSymbol,
    };

    fn addr(b: u8) -> ScVal {
        ScVal::Address(ScAddress::Contract(ContractId(Hash([b; 32]))))
    }
    fn addr_json(b: u8) -> Value {
        to_json(&addr(b))
    }
    fn sym(s: &str) -> ScVal {
        ScVal::Symbol(ScSymbol(s.try_into().unwrap()))
    }
    fn amt(n: i64) -> ScVal {
        ScVal::I128(Int128Parts {
            hi: if n < 0 { -1 } else { 0 },
            lo: n as u64,
        })
    }
    fn ev(topics: Vec<ScVal>, data: ScVal) -> ContractEventV0 {
        ContractEventV0 {
            topics: topics.try_into().unwrap(),
            data,
        }
    }

    #[test]
    fn sac_transfer_with_asset_and_muxed_map() {
        let data = ScVal::Map(Some(ScMap(
            vec![
                ScMapEntry {
                    key: sym("amount"),
                    val: amt(10),
                },
                ScMapEntry {
                    key: sym("to_muxed_id"),
                    val: ScVal::U64(u64::MAX),
                },
            ]
            .try_into()
            .unwrap(),
        )));
        let asset = ScVal::String(ScString("native".try_into().unwrap()));
        let got = decode(&ev(vec![sym("transfer"), addr(1), addr(2), asset], data)).unwrap();
        assert_eq!(
            got,
            json!({ "from": addr_json(1), "to": addr_json(2), "amount": "10",
                    "to_muxed_id": "18446744073709551615", "asset": "native" })
        );
    }

    #[test]
    fn mint_and_clawback_before_and_after_cap67() {
        let post = decode(&ev(vec![sym("mint"), addr(2)], amt(5))).unwrap();
        assert_eq!(post, json!({ "to": addr_json(2), "amount": "5" }));
        let pre = decode(&ev(vec![sym("mint"), addr(9), addr(2)], amt(5))).unwrap();
        assert_eq!(
            pre,
            json!({ "admin": addr_json(9), "to": addr_json(2), "amount": "5" })
        );
        let claw = decode(&ev(vec![sym("clawback"), addr(9), addr(3)], amt(1))).unwrap();
        assert_eq!(claw["admin"], addr_json(9));
        assert_eq!(claw["from"], addr_json(3));
    }

    #[test]
    fn fee_refund_is_negative() {
        let got = decode(&ev(vec![sym("fee"), addr(1)], amt(-42))).unwrap();
        assert_eq!(got, json!({ "from": addr_json(1), "amount": "-42" }));
    }

    #[test]
    fn approve_and_admin_events() {
        let data = ScVal::Vec(Some(vec![amt(7), ScVal::U32(500)].try_into().unwrap()));
        let got = decode(&ev(vec![sym("approve"), addr(1), addr(2)], data)).unwrap();
        assert_eq!(got["expiration_ledger"], json!(500));
        let got = decode(&ev(vec![sym("set_admin"), addr(1)], addr(2))).unwrap();
        assert_eq!(got["new_admin"], addr_json(2));
        let got = decode(&ev(
            vec![sym("set_authorized"), addr(1)],
            ScVal::Bool(false),
        ))
        .unwrap();
        assert_eq!(got, json!({ "id": addr_json(1), "authorized": false }));
    }

    #[test]
    fn non_token_shapes_are_rejected() {
        assert!(decode(&ev(vec![sym("transfer"), addr(1)], amt(1))).is_none());
        assert!(decode(&ev(vec![sym("transfer"), addr(1), addr(2)], ScVal::U32(1))).is_none());
        assert!(decode(&ev(vec![sym("burn"), ScVal::U32(1)], amt(1))).is_none());
        assert!(decode(&ev(vec![sym("misc")], ScVal::U32(7))).is_none());
        let bad_map = ScVal::Map(Some(ScMap(
            vec![
                ScMapEntry {
                    key: sym("amount"),
                    val: amt(1),
                },
                ScMapEntry {
                    key: sym("x"),
                    val: amt(1),
                },
            ]
            .try_into()
            .unwrap(),
        )));
        assert!(decode(&ev(vec![sym("mint"), addr(1)], bad_map)).is_none());
    }
}
