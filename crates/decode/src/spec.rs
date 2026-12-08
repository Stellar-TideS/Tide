//! Contract interface specs and spec-driven ("typed") decoding.
//!
//! Typed JSON follows the generic conventions (big integers as strings, bytes as hex)
//! and adds structure from the spec:
//! - named struct → object (key order is not significant; Postgres jsonb reorders keys); tuple struct → array
//! - enum and error enum → case name
//! - union → `"Case"` for unit cases, `{"Case": [values…]}` for tuple cases
//! - option → value or `null`; result → `{"ok": v}` or `{"error": v}`
//! - map with symbol or string keys → object; any other map → `[{"key", "value"}]`

use std::collections::HashMap;

use serde_json::{Map, Value, json};
use stellar_xdr::{
    ContractEventV0, Limits, ScError, ScSpecEntry, ScSpecEventDataFormat,
    ScSpecEventParamLocationV0, ScSpecEventV0, ScSpecTypeDef, ScSpecUdtEnumV0,
    ScSpecUdtErrorEnumV0, ScSpecUdtStructV0, ScSpecUdtUnionCaseV0, ScSpecUdtUnionV0, ScVal,
    StringM, WriteXdr,
};

use crate::scval::{as_text, to_json};

/// Deepest type nesting followed before giving up; bounds recursion on hostile specs.
const MAX_DEPTH: u32 = 64;

#[derive(Debug, thiserror::Error)]
pub enum SpecError {
    #[error("cannot read spec from wasm: {0}")]
    Wasm(String),
    #[error("invalid spec XDR: {0}")]
    Xdr(#[from] stellar_xdr::Error),
}

#[derive(Debug, Clone)]
enum Udt {
    Struct(ScSpecUdtStructV0),
    Union(ScSpecUdtUnionV0),
    Enum(ScSpecUdtEnumV0),
    Error(ScSpecUdtErrorEnumV0),
}

/// A parsed contract spec with lookup tables for decoding.
#[derive(Debug, Clone)]
pub struct ContractSpec {
    entries: Vec<ScSpecEntry>,
    events: Vec<ScSpecEventV0>,
    udts: HashMap<String, Udt>,
}

/// Value did not fit the spec type.
#[derive(Debug)]
struct Mismatch;

type Typed = Result<Value, Mismatch>;

impl ContractSpec {
    pub fn new(entries: Vec<ScSpecEntry>) -> Self {
        let mut events = Vec::new();
        let mut udts = HashMap::new();
        for e in &entries {
            match e {
                ScSpecEntry::EventV0(ev) => events.push(ev.clone()),
                ScSpecEntry::UdtStructV0(s) => {
                    udts.insert(text(&s.name), Udt::Struct(s.clone()));
                }
                ScSpecEntry::UdtUnionV0(u) => {
                    udts.insert(text(&u.name), Udt::Union(u.clone()));
                }
                ScSpecEntry::UdtEnumV0(en) => {
                    udts.insert(text(&en.name), Udt::Enum(en.clone()));
                }
                ScSpecEntry::UdtErrorEnumV0(er) => {
                    udts.insert(text(&er.name), Udt::Error(er.clone()));
                }
                ScSpecEntry::FunctionV0(_) => {}
            }
        }
        Self {
            entries,
            events,
            udts,
        }
    }

    /// Reads the `contractspecv0` section. A wasm without one yields an empty spec.
    pub fn from_wasm(wasm: &[u8]) -> Result<Self, SpecError> {
        match soroban_spec::read::from_wasm(wasm) {
            Ok(entries) => Ok(Self::new(entries)),
            Err(soroban_spec::read::FromWasmError::NotFound) => Ok(Self::new(Vec::new())),
            Err(e) => Err(SpecError::Wasm(e.to_string())),
        }
    }

    /// Parses entries stored by [`ContractSpec::to_xdr`].
    pub fn from_xdr(bytes: &[u8]) -> Result<Self, SpecError> {
        Ok(Self::new(soroban_spec::read::parse_raw(bytes)?))
    }

    /// Concatenated entry XDR, the same layout as the wasm custom section.
    pub fn to_xdr(&self) -> Result<Vec<u8>, SpecError> {
        let mut out = Vec::new();
        for e in &self.entries {
            out.extend(e.to_xdr(Limits::none())?);
        }
        Ok(out)
    }

    /// The spec entries as JSON, for display.
    pub fn to_json(&self) -> Value {
        serde_json::to_value(&self.entries).unwrap_or(Value::Null)
    }

    pub fn entries(&self) -> &[ScSpecEntry] {
        &self.entries
    }

    /// Names of the events the spec declares.
    pub fn event_names(&self) -> Vec<String> {
        self.events.iter().map(|e| text(&e.name)).collect()
    }

    pub fn has_events(&self) -> bool {
        !self.events.is_empty()
    }

    /// Matches an event against the spec's event definitions.
    /// Returns the spec event name and its parameters as typed JSON.
    pub fn decode_event(&self, body: &ContractEventV0) -> Option<(String, Value)> {
        self.events
            .iter()
            .find_map(|ev| self.match_event(ev, body).ok().flatten())
    }

    fn match_event(
        &self,
        ev: &ScSpecEventV0,
        body: &ContractEventV0,
    ) -> Result<Option<(String, Value)>, Mismatch> {
        let topic_params: Vec<_> = ev
            .params
            .iter()
            .filter(|p| p.location == ScSpecEventParamLocationV0::TopicList)
            .collect();
        let data_params: Vec<_> = ev
            .params
            .iter()
            .filter(|p| p.location == ScSpecEventParamLocationV0::Data)
            .collect();
        let prefix = ev.prefix_topics.len();
        if body.topics.len() != prefix + topic_params.len() {
            return Ok(None);
        }
        let prefix_matches = ev
            .prefix_topics
            .iter()
            .zip(body.topics.iter())
            .all(|(want, got)| matches!(got, ScVal::Symbol(s) if s == want));
        if !prefix_matches {
            return Ok(None);
        }

        let mut values: HashMap<String, Value> = HashMap::new();
        for (p, t) in topic_params.iter().zip(body.topics.iter().skip(prefix)) {
            values.insert(text(&p.name), self.typed(t, &p.type_, 0)?);
        }
        match ev.data_format {
            ScSpecEventDataFormat::SingleValue => match data_params.as_slice() {
                [] if body.data == ScVal::Void => {}
                [p] => {
                    values.insert(text(&p.name), self.typed(&body.data, &p.type_, 0)?);
                }
                _ => return Err(Mismatch),
            },
            ScSpecEventDataFormat::Vec => {
                let items: &[ScVal] = match &body.data {
                    ScVal::Vec(Some(v)) => v.as_slice(),
                    ScVal::Vec(None) | ScVal::Void => &[],
                    _ => return Err(Mismatch),
                };
                if items.len() != data_params.len() {
                    return Err(Mismatch);
                }
                for (p, v) in data_params.iter().zip(items) {
                    values.insert(text(&p.name), self.typed(v, &p.type_, 0)?);
                }
            }
            ScSpecEventDataFormat::Map => {
                let ScVal::Map(map) = &body.data else {
                    return Err(Mismatch);
                };
                let entries = map.as_ref().map(|m| m.as_slice()).unwrap_or_default();
                let mut found = 0;
                for p in &data_params {
                    let name = text(&p.name);
                    let hit = entries.iter().find(
                        |e| matches!(&e.key, ScVal::Symbol(s) if s.as_slice() == name.as_bytes()),
                    );
                    let v = match hit {
                        Some(e) => {
                            found += 1;
                            self.typed(&e.val, &p.type_, 0)?
                        }
                        // SDK v28+ omits void fields from map events ("sparse").
                        None if allows_void(&p.type_) => Value::Null,
                        None => return Err(Mismatch),
                    };
                    values.insert(name, v);
                }
                if found != entries.len() {
                    return Err(Mismatch);
                }
            }
        }

        // Only declared params; unknown names were rejected above.
        let mut fields = Map::with_capacity(ev.params.len());
        for p in ev.params.iter() {
            let name = text(&p.name);
            if let Some(v) = values.remove(&name) {
                fields.insert(name, v);
            }
        }
        Ok(Some((text(&ev.name), Value::Object(fields))))
    }

    fn typed(&self, v: &ScVal, t: &ScSpecTypeDef, depth: u32) -> Typed {
        if depth > MAX_DEPTH {
            return Err(Mismatch);
        }
        let d = depth + 1;
        Ok(match (t, v) {
            (ScSpecTypeDef::Val, _) => to_json(v),
            (ScSpecTypeDef::Bool, ScVal::Bool(_))
            | (ScSpecTypeDef::Void, ScVal::Void)
            | (ScSpecTypeDef::Error, ScVal::Error(_))
            | (ScSpecTypeDef::U32, ScVal::U32(_))
            | (ScSpecTypeDef::I32, ScVal::I32(_))
            | (ScSpecTypeDef::U64, ScVal::U64(_))
            | (ScSpecTypeDef::I64, ScVal::I64(_))
            | (ScSpecTypeDef::Timepoint, ScVal::Timepoint(_))
            | (ScSpecTypeDef::Duration, ScVal::Duration(_))
            | (ScSpecTypeDef::U128, ScVal::U128(_))
            | (ScSpecTypeDef::I128, ScVal::I128(_))
            | (ScSpecTypeDef::U256, ScVal::U256(_))
            | (ScSpecTypeDef::I256, ScVal::I256(_))
            | (ScSpecTypeDef::Bytes, ScVal::Bytes(_))
            | (ScSpecTypeDef::String, ScVal::String(_))
            | (ScSpecTypeDef::Symbol, ScVal::Symbol(_))
            | (ScSpecTypeDef::Address | ScSpecTypeDef::MuxedAddress, ScVal::Address(_)) => {
                to_json(v)
            }
            (ScSpecTypeDef::BytesN(n), ScVal::Bytes(b)) if b.len() == n.n as usize => to_json(v),
            (ScSpecTypeDef::Option(_), ScVal::Void) => Value::Null,
            (ScSpecTypeDef::Option(o), _) => self.typed(v, &o.value_type, d)?,
            (ScSpecTypeDef::Result(r), ScVal::Error(_)) => {
                json!({ "error": self.typed(v, &r.error_type, d)? })
            }
            (ScSpecTypeDef::Result(r), _) => json!({ "ok": self.typed(v, &r.ok_type, d)? }),
            (ScSpecTypeDef::Vec(t), ScVal::Vec(items)) => Value::Array(
                items
                    .iter()
                    .flat_map(|i| i.iter())
                    .map(|i| self.typed(i, &t.element_type, d))
                    .collect::<Result<_, _>>()?,
            ),
            (ScSpecTypeDef::Map(m), ScVal::Map(entries)) => {
                let entries = entries.as_ref().map(|e| e.as_slice()).unwrap_or_default();
                if matches!(*m.key_type, ScSpecTypeDef::Symbol | ScSpecTypeDef::String) {
                    let mut out = Map::with_capacity(entries.len());
                    for e in entries {
                        let k = as_text(&e.key).ok_or(Mismatch)?;
                        out.insert(k, self.typed(&e.val, &m.value_type, d)?);
                    }
                    Value::Object(out)
                } else {
                    Value::Array(
                        entries
                            .iter()
                            .map(|e| {
                                Ok(json!({
                                    "key": self.typed(&e.key, &m.key_type, d)?,
                                    "value": self.typed(&e.val, &m.value_type, d)?,
                                }))
                            })
                            .collect::<Result<_, _>>()?,
                    )
                }
            }
            (ScSpecTypeDef::Tuple(t), ScVal::Vec(Some(items))) => {
                if items.len() != t.value_types.len() {
                    return Err(Mismatch);
                }
                Value::Array(
                    items
                        .iter()
                        .zip(t.value_types.iter())
                        .map(|(i, t)| self.typed(i, t, d))
                        .collect::<Result<_, _>>()?,
                )
            }
            (ScSpecTypeDef::Udt(u), _) => {
                let udt = self.udts.get(&text(&u.name)).ok_or(Mismatch)?;
                self.typed_udt(v, udt, d)?
            }
            _ => return Err(Mismatch),
        })
    }

    fn typed_udt(&self, v: &ScVal, udt: &Udt, d: u32) -> Typed {
        Ok(match (udt, v) {
            (Udt::Struct(s), ScVal::Vec(Some(items))) if is_tuple_struct(s) => {
                if items.len() != s.fields.len() {
                    return Err(Mismatch);
                }
                Value::Array(
                    items
                        .iter()
                        .zip(s.fields.iter())
                        .map(|(i, f)| self.typed(i, &f.type_, d))
                        .collect::<Result<_, _>>()?,
                )
            }
            (Udt::Struct(s), ScVal::Map(Some(entries))) if !is_tuple_struct(s) => {
                if entries.len() != s.fields.len() {
                    return Err(Mismatch);
                }
                let mut out = Map::with_capacity(s.fields.len());
                for f in s.fields.iter() {
                    let name = text(&f.name);
                    let e = entries
                        .iter()
                        .find(|e| matches!(&e.key, ScVal::Symbol(k) if k.as_slice() == name.as_bytes()))
                        .ok_or(Mismatch)?;
                    out.insert(name, self.typed(&e.val, &f.type_, d)?);
                }
                Value::Object(out)
            }
            (Udt::Union(u), ScVal::Vec(Some(items))) => {
                let (tag, rest) = items.split_first().ok_or(Mismatch)?;
                let ScVal::Symbol(tag) = tag else {
                    return Err(Mismatch);
                };
                let case = u
                    .cases
                    .iter()
                    .find(|c| case_name(c).as_bytes() == tag.as_slice())
                    .ok_or(Mismatch)?;
                match case {
                    ScSpecUdtUnionCaseV0::VoidV0(c) if rest.is_empty() => {
                        Value::String(text(&c.name))
                    }
                    ScSpecUdtUnionCaseV0::TupleV0(c) if rest.len() == c.type_.len() => {
                        let values = rest
                            .iter()
                            .zip(c.type_.iter())
                            .map(|(i, t)| self.typed(i, t, d))
                            .collect::<Result<Vec<_>, _>>()?;
                        json!({ text(&c.name): values })
                    }
                    _ => return Err(Mismatch),
                }
            }
            (Udt::Enum(e), ScVal::U32(n)) => {
                let c = e.cases.iter().find(|c| c.value == *n).ok_or(Mismatch)?;
                Value::String(text(&c.name))
            }
            (Udt::Error(e), ScVal::Error(ScError::Contract(n)) | ScVal::U32(n)) => {
                let c = e.cases.iter().find(|c| c.value == *n).ok_or(Mismatch)?;
                Value::String(text(&c.name))
            }
            _ => return Err(Mismatch),
        })
    }
}

fn allows_void(t: &ScSpecTypeDef) -> bool {
    matches!(t, ScSpecTypeDef::Option(_) | ScSpecTypeDef::Void)
}

fn is_tuple_struct(s: &ScSpecUdtStructV0) -> bool {
    !s.fields.is_empty()
        && s.fields
            .iter()
            .all(|f| f.name.as_slice().iter().all(u8::is_ascii_digit))
}

fn case_name(c: &ScSpecUdtUnionCaseV0) -> String {
    match c {
        ScSpecUdtUnionCaseV0::VoidV0(c) => text(&c.name),
        ScSpecUdtUnionCaseV0::TupleV0(c) => text(&c.name),
    }
}

fn text<const N: u32>(s: &StringM<N>) -> String {
    String::from_utf8_lossy(s.as_slice()).into_owned()
}
