//! Types shared by every Tide crate.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// A Stellar network Tide can index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Mainnet,
    Testnet,
    /// A standalone network, e.g. `stellar/quickstart --local`.
    Local,
}

impl Network {
    pub const ALL: [Network; 3] = [Network::Mainnet, Network::Testnet, Network::Local];

    /// Stable identifier used in the database and the API.
    pub fn as_str(self) -> &'static str {
        match self {
            Network::Mainnet => "mainnet",
            Network::Testnet => "testnet",
            Network::Local => "local",
        }
    }

    /// Network passphrase, used to confirm an RPC endpoint serves this network.
    pub fn passphrase(self) -> &'static str {
        match self {
            Network::Mainnet => "Public Global Stellar Network ; September 2015",
            Network::Testnet => "Test SDF Network ; September 2015",
            Network::Local => "Standalone Network ; February 2017",
        }
    }
}

impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("unknown network {0:?}, expected mainnet, testnet or local")]
pub struct UnknownNetwork(pub String);

impl FromStr for Network {
    type Err = UnknownNetwork;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "mainnet" | "pubnet" | "public" => Ok(Network::Mainnet),
            "testnet" => Ok(Network::Testnet),
            "local" | "standalone" => Ok(Network::Local),
            other => Err(UnknownNetwork(other.to_owned())),
        }
    }
}

/// Where an event was emitted relative to its transaction (CAP-67 stages).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStage {
    /// Fee charged before any transaction in the ledger applied.
    BeforeAllTxs,
    /// Emitted by an operation.
    Operation,
    /// Emitted after the transaction applied, e.g. fee refunds.
    AfterTx,
    /// Emitted after every transaction in the ledger applied.
    AfterAllTxs,
}

impl EventStage {
    pub fn as_str(self) -> &'static str {
        match self {
            EventStage::BeforeAllTxs => "before_all_txs",
            EventStage::Operation => "operation",
            EventStage::AfterTx => "after_tx",
            EventStage::AfterAllTxs => "after_all_txs",
        }
    }
}

/// The code a contract runs, as recorded in its instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Executable {
    Wasm {
        hash: [u8; 32],
    },
    /// Built-in Stellar Asset Contract; it has no wasm.
    StellarAsset,
    /// CAP-85: the wasm hash is stored by `owner` under the executable tag `tag`.
    /// `hash` is the resolved value, if known.
    ExternalRef {
        owner: String,
        tag: String,
        hash: Option<[u8; 32]>,
    },
    /// No instance was found (not deployed yet, or archived).
    Missing,
}

impl Executable {
    pub fn kind(&self) -> &'static str {
        match self {
            Executable::Wasm { .. } => "wasm",
            Executable::StellarAsset => "stellar_asset",
            Executable::ExternalRef { .. } => "external_ref",
            Executable::Missing => "missing",
        }
    }

    /// The wasm hash that runs, if any.
    pub fn wasm_hash(&self) -> Option<[u8; 32]> {
        match self {
            Executable::Wasm { hash } => Some(*hash),
            Executable::ExternalRef { hash, .. } => *hash,
            Executable::StellarAsset | Executable::Missing => None,
        }
    }
}

/// An event's position in its network: `(ledger, tx_index, event_index)`.
/// Its text form `ledger-tx-event` is the public event id and pagination cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventPosition {
    pub ledger: u32,
    pub tx_index: u32,
    pub event_index: u32,
}

impl fmt::Display for EventPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.ledger, self.tx_index, self.event_index)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid event id {0:?}: expected ledger-tx-event")]
pub struct InvalidEventPosition(pub String);

impl FromStr for EventPosition {
    type Err = InvalidEventPosition;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || InvalidEventPosition(s.to_owned());
        let mut parts = s.split('-').map(|p| p.parse::<u32>().map_err(|_| bad()));
        let (Some(ledger), Some(tx_index), Some(event_index), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(bad());
        };
        Ok(Self {
            ledger: ledger?,
            tx_index: tx_index?,
            event_index: event_index?,
        })
    }
}

/// Maximum topics on a Soroban event.
pub const MAX_TOPICS: usize = 4;

/// A topic filter with Stellar RPC `getEvents` semantics. Each segment matches one
/// topic in its generic JSON form; `"*"` matches any single topic and a trailing
/// `"**"` matches any number of remaining topics. Without `"**"` the event must
/// have exactly as many topics as the filter has segments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TopicFilter(pub Vec<serde_json::Value>);

#[derive(Debug, thiserror::Error)]
#[error("invalid topic filter: {0}")]
pub struct InvalidTopicFilter(pub &'static str);

impl TopicFilter {
    const ANY: &'static str = "*";
    const REST: &'static str = "**";

    pub fn validate(&self) -> Result<(), InvalidTopicFilter> {
        let segs = &self.0;
        if segs.is_empty() {
            return Err(InvalidTopicFilter("must have at least one segment"));
        }
        let rest_at = segs.iter().position(|s| s.as_str() == Some(Self::REST));
        if let Some(i) = rest_at
            && i != segs.len() - 1
        {
            return Err(InvalidTopicFilter(
                "\"**\" is only allowed as the last segment",
            ));
        }
        let fixed = segs.len() - usize::from(rest_at.is_some());
        if fixed > MAX_TOPICS {
            return Err(InvalidTopicFilter("more than 4 topic segments"));
        }
        Ok(())
    }

    pub fn matches(&self, topics: &[serde_json::Value]) -> bool {
        for (i, seg) in self.0.iter().enumerate() {
            match seg.as_str() {
                Some(Self::REST) => return true,
                Some(Self::ANY) if i < topics.len() => {}
                _ if topics.get(i) == Some(seg) => {}
                _ => return false,
            }
        }
        topics.len() == self.0.len()
    }

    /// True if no filters are set or any filter matches.
    pub fn any_matches(filters: &[TopicFilter], topics: &[serde_json::Value]) -> bool {
        filters.is_empty() || filters.iter().any(|f| f.matches(topics))
    }
}

/// Comparison for a [`FieldFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FieldOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    Exists,
}

/// A condition on an event's decoded JSON.
///
/// `path` is dot-separated and starts at `topics`, `data` or `fields`, e.g. `fields.amount`
/// or `topics.1`; numeric segments index arrays. Integers compare numerically whether
/// they are JSON numbers or decimal strings, so big integers work. A missing path never
/// matches, except `exists` with value `false`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldFilter {
    pub path: String,
    pub op: FieldOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
}

/// Maximum field filters on one subscription.
pub const MAX_FIELD_FILTERS: usize = 16;

#[derive(Debug, thiserror::Error)]
#[error("invalid field filter on {path:?}: {reason}")]
pub struct InvalidFieldFilter {
    pub path: String,
    pub reason: &'static str,
}

/// The parts of an event field filters can see.
#[derive(Debug, Clone, Copy)]
pub struct EventJson<'a> {
    pub topics: &'a serde_json::Value,
    pub data: &'a serde_json::Value,
    pub fields: Option<&'a serde_json::Value>,
}

impl FieldFilter {
    pub fn validate(&self) -> Result<(), InvalidFieldFilter> {
        let bad = |reason| {
            Err(InvalidFieldFilter {
                path: self.path.clone(),
                reason,
            })
        };
        let root = self.path.split('.').next().unwrap_or_default();
        if !matches!(root, "topics" | "data" | "fields") {
            return bad("path must start with topics, data or fields");
        }
        if self.path.split('.').any(str::is_empty) {
            return bad("empty path segment");
        }
        match (self.op, &self.value) {
            (FieldOp::Exists, None | Some(serde_json::Value::Bool(_))) => Ok(()),
            (FieldOp::Exists, Some(_)) => bad("exists takes true, false or no value"),
            (_, None) => bad("value is required"),
            (FieldOp::In, Some(serde_json::Value::Array(_))) => Ok(()),
            (FieldOp::In, Some(_)) => bad("in takes an array"),
            (FieldOp::Gt | FieldOp::Gte | FieldOp::Lt | FieldOp::Lte, Some(v)) => {
                if as_integer(v).is_some() {
                    Ok(())
                } else {
                    bad("ordering comparisons take an integer")
                }
            }
            _ => Ok(()),
        }
    }

    pub fn matches(&self, ev: EventJson<'_>) -> bool {
        let found = lookup(ev, &self.path);
        let want = self.value.as_ref();
        match (self.op, found) {
            (FieldOp::Exists, f) => {
                let present = f.is_some_and(|v| !v.is_null());
                present == want.and_then(serde_json::Value::as_bool).unwrap_or(true)
            }
            (_, None) => false,
            (FieldOp::Eq, Some(v)) => want.is_some_and(|w| json_eq(v, w)),
            (FieldOp::Ne, Some(v)) => want.is_some_and(|w| !json_eq(v, w)),
            (FieldOp::In, Some(v)) => want
                .and_then(serde_json::Value::as_array)
                .is_some_and(|ws| ws.iter().any(|w| json_eq(v, w))),
            (op, Some(v)) => {
                let (Some(a), Some(b)) = (as_integer(v), want.and_then(as_integer)) else {
                    return false;
                };
                let ord = cmp_integers(&a, &b);
                match op {
                    FieldOp::Gt => ord.is_gt(),
                    FieldOp::Gte => ord.is_ge(),
                    FieldOp::Lt => ord.is_lt(),
                    _ => ord.is_le(),
                }
            }
        }
    }

    /// True if every filter matches.
    pub fn all_match(filters: &[FieldFilter], ev: EventJson<'_>) -> bool {
        filters.iter().all(|f| f.matches(ev))
    }
}

fn lookup<'a>(ev: EventJson<'a>, path: &str) -> Option<&'a serde_json::Value> {
    let mut segs = path.split('.');
    let mut cur = match segs.next()? {
        "topics" => ev.topics,
        "data" => ev.data,
        "fields" => ev.fields?,
        _ => return None,
    };
    for seg in segs {
        cur = match cur {
            serde_json::Value::Object(m) => m.get(seg)?,
            serde_json::Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn json_eq(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    match (as_integer(a), as_integer(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a == b,
    }
}

/// A canonical integer: sign and digits without leading zeros (`"0"` is non-negative).
#[derive(Debug, PartialEq, Eq)]
struct BigInt {
    negative: bool,
    digits: String,
}

fn as_integer(v: &serde_json::Value) -> Option<BigInt> {
    let s = match v {
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
        serde_json::Value::String(s) => s.clone(),
        _ => return None,
    };
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.as_str()),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let trimmed = digits.trim_start_matches('0');
    let digits = if trimmed.is_empty() { "0" } else { trimmed };
    Some(BigInt {
        negative: negative && digits != "0",
        digits: digits.to_owned(),
    })
}

fn cmp_integers(a: &BigInt, b: &BigInt) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let magnitude = a
        .digits
        .len()
        .cmp(&b.digits.len())
        .then_with(|| a.digits.cmp(&b.digits));
    match (a.negative, b.negative) {
        (false, false) => magnitude,
        (true, true) => magnitude.reverse(),
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
    }
}

/// A contract address (`C...` strkey) validated on construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContractAddress {
    text: String,
    bytes: [u8; 32],
}

impl ContractAddress {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let text = stellar_strkey::Contract(bytes)
            .to_string()
            .as_str()
            .to_owned();
        Self { text, bytes }
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn bytes(&self) -> &[u8; 32] {
        &self.bytes
    }
}

impl fmt::Display for ContractAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid contract address {0:?}: expected a C... strkey")]
pub struct InvalidContractAddress(pub String);

impl FromStr for ContractAddress {
    type Err = InvalidContractAddress;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let c = stellar_strkey::Contract::from_string(s.trim())
            .map_err(|_| InvalidContractAddress(s.to_owned()))?;
        Ok(Self::from_bytes(c.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contract_address_validates() {
        let a: ContractAddress = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            .parse()
            .unwrap();
        assert_eq!(a.bytes(), &[0; 32]);
        assert!(
            "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
                .parse::<ContractAddress>()
                .is_err()
        );
        assert!("nope".parse::<ContractAddress>().is_err());
    }

    #[test]
    fn event_position_round_trips_and_orders() {
        let p: EventPosition = "65000000-12-3".parse().unwrap();
        assert_eq!(p.to_string(), "65000000-12-3");
        assert!(p < "65000000-13-0".parse().unwrap());
        for bad in ["", "1-2", "1-2-3-4", "a-1-2", "-1-2-3"] {
            assert!(bad.parse::<EventPosition>().is_err(), "{bad}");
        }
    }

    #[test]
    fn topic_filters_follow_rpc_semantics() {
        use serde_json::json;
        let f = |v: serde_json::Value| -> TopicFilter { serde_json::from_value(v).unwrap() };
        let topics = [json!("transfer"), json!("GA"), json!("GB")];
        assert!(f(json!(["transfer", "*", "*"])).matches(&topics));
        assert!(f(json!(["transfer", "**"])).matches(&topics));
        assert!(f(json!(["**"])).matches(&topics));
        assert!(!f(json!(["transfer"])).matches(&topics));
        assert!(!f(json!(["transfer", "*"])).matches(&topics));
        assert!(!f(json!(["mint", "**"])).matches(&topics));
        assert!(f(json!(["*", "GA", "GB"])).matches(&topics));
        assert!(!f(json!(["*", "*", "*", "*"])).matches(&topics));
        assert!(f(json!(["cfg", 3])).matches(&[json!("cfg"), json!(3)]));
        assert!(TopicFilter::any_matches(&[], &topics));

        assert!(f(json!([])).validate().is_err());
        assert!(f(json!(["**", "x"])).validate().is_err());
        assert!(f(json!(["a", "b", "c", "d", "e"])).validate().is_err());
        assert!(f(json!(["a", "b", "c", "d", "**"])).validate().is_ok());
    }

    #[test]
    fn field_filters_compare_big_integers_and_paths() {
        use serde_json::json;
        let topics = json!(["transfer", "GA", "GB"]);
        let data = json!("5");
        let fields = json!({
            "amount": "340282366920938463463374607431768211455",
            "to": "GB",
            "memo": null,
            "nested": {"list": [1, "-20"]}
        });
        let ev = EventJson {
            topics: &topics,
            data: &data,
            fields: Some(&fields),
        };
        let f = |v: serde_json::Value| -> FieldFilter {
            let f: FieldFilter = serde_json::from_value(v).unwrap();
            f.validate().unwrap();
            f
        };
        assert!(f(json!({"path": "fields.amount", "op": "gt", "value": "340282366920938463463374607431768211454"})).matches(ev));
        assert!(f(json!({"path": "fields.amount", "op": "gte", "value": 1})).matches(ev));
        assert!(!f(json!({"path": "fields.amount", "op": "lt", "value": "-1"})).matches(ev));
        assert!(f(json!({"path": "fields.nested.list.1", "op": "lt", "value": -3})).matches(ev));
        assert!(f(json!({"path": "fields.nested.list.0", "op": "eq", "value": "001"})).matches(ev));
        assert!(f(json!({"path": "data", "op": "eq", "value": 5})).matches(ev));
        assert!(f(json!({"path": "topics.2", "op": "in", "value": ["GA", "GB"]})).matches(ev));
        assert!(f(json!({"path": "topics.0", "op": "ne", "value": "mint"})).matches(ev));
        assert!(f(json!({"path": "fields.to", "op": "exists"})).matches(ev));
        assert!(!f(json!({"path": "fields.memo", "op": "exists"})).matches(ev));
        assert!(f(json!({"path": "fields.nope", "op": "exists", "value": false})).matches(ev));
        // Missing paths never match other ops.
        assert!(!f(json!({"path": "fields.nope", "op": "ne", "value": 1})).matches(ev));
        assert!(!f(json!({"path": "topics.9", "op": "eq", "value": "x"})).matches(ev));
        // Zero has one sign.
        assert!(f(json!({"path": "data", "op": "gt", "value": "-0"})).matches(ev));

        for bad in [
            json!({"path": "amount", "op": "eq", "value": 1}),
            json!({"path": "fields..a", "op": "eq", "value": 1}),
            json!({"path": "fields.a", "op": "eq"}),
            json!({"path": "fields.a", "op": "gt", "value": "abc"}),
            json!({"path": "fields.a", "op": "in", "value": 1}),
            json!({"path": "fields.a", "op": "exists", "value": 1}),
        ] {
            let f: FieldFilter = serde_json::from_value(bad.clone()).unwrap();
            assert!(f.validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn network_round_trips() {
        for n in Network::ALL {
            assert_eq!(n.as_str().parse::<Network>().unwrap(), n);
        }
        assert!("futurenet".parse::<Network>().is_err());
    }
}
