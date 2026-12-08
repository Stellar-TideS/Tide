//! Parses `LedgerCloseMeta` and checks that ledgers chain correctly.
//!
//! RPC output is untrusted: every header hash is recomputed, and each ledger must
//! name the previous ledger's hash. Event positions are assigned before filtering,
//! so an event keeps the same id no matter which contracts are watched.
//!
//! Parsing yields, in execution order, the watched contracts' events and every write
//! to their instance (upgrades) or to the CAP-85 tag entries they run. Decoding is a
//! separate pass (see `pipeline`) so each event uses the executable in effect when it
//! was emitted.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use stellar_xdr::{
    ContractDataDurability, ContractEvent, ContractEventType, ContractExecutable, LedgerCloseMeta,
    LedgerEntryChange, LedgerEntryChanges, LedgerEntryData, LedgerHeaderHistoryEntry, Limits,
    ReadXdr, ScAddress, ScVal, TransactionEventStage, TransactionMeta, TransactionResultPair,
    TransactionResultResult, WriteXdr,
};
use tide_core::EventStage;
use tide_store::Cursor;

use crate::rpc::LedgerInfo;

/// Maximum XDR nesting accepted; bounds recursion on hostile input.
pub const XDR_DEPTH_LIMIT: u32 = 500;

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger {sequence}: invalid XDR: {source}")]
    Xdr {
        sequence: u32,
        source: stellar_xdr::Error,
    },
    #[error("ledger {sequence}: header hash {claimed} does not match computed {computed}")]
    HeaderHash {
        sequence: u32,
        claimed: String,
        computed: String,
    },
    #[error("ledger {reported}: RPC metadata disagrees with the ledger header: {detail}")]
    Reported { reported: u32, detail: String },
    #[error("ledger sequence gap: expected {expected}, got {got}")]
    Sequence { expected: u32, got: u32 },
    #[error("ledger {sequence}: previous hash does not match stored hash of ledger {prev}")]
    PrevHash { sequence: u32, prev: u32 },
    #[error("ledger {sequence}: close time {close_time} out of range")]
    CloseTime { sequence: u32, close_time: u64 },
}

/// What to extract from ledgers.
#[derive(Debug, Clone, Default)]
pub struct WatchSet {
    pub contracts: HashSet<[u8; 32]>,
    /// CAP-85 `(owner strkey, tag)` entries that watched contracts run.
    pub external_refs: HashSet<(String, String)>,
}

/// A watched contract's event, not yet decoded.
#[derive(Debug, Clone)]
pub struct RawEvent {
    pub tx_index: u32,
    pub event_index: u32,
    pub op_index: Option<u32>,
    pub stage: EventStage,
    pub tx_hash: [u8; 32],
    pub tx_successful: bool,
    pub contract: [u8; 32],
    /// `contract` or `system`.
    pub event_type: &'static str,
    pub event: ContractEvent,
}

/// What an entry held before a write, from the metadata's `State` pre-image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Before<T> {
    /// No pre-image in the metadata.
    Unknown,
    /// The entry was created by this write.
    Absent,
    Value(T),
}

/// Something that happened in a ledger, in execution order.
#[derive(Debug, Clone)]
pub enum Item {
    Event(Box<RawEvent>),
    /// A watched contract's instance was written (deploy, upgrade or restore).
    Instance {
        contract: [u8; 32],
        executable: ContractExecutable,
        before: Before<ContractExecutable>,
    },
    /// A CAP-85 executable tag entry was written; `hash` is `None` if the value is malformed.
    TagValue {
        owner: String,
        tag: String,
        hash: Option<[u8; 32]>,
        before: Before<Option<[u8; 32]>>,
    },
}

/// A verified ledger and what it contains for the watch set.
#[derive(Debug, Clone)]
pub struct ParsedLedger {
    pub cursor: Cursor,
    pub prev_hash: [u8; 32],
    pub items: Vec<Item>,
    /// Wasm uploaded or restored in this ledger, by hash.
    pub uploads: HashMap<[u8; 32], Vec<u8>>,
}

impl ParsedLedger {
    pub fn events(&self) -> impl Iterator<Item = &RawEvent> {
        self.items.iter().filter_map(|i| match i {
            Item::Event(e) => Some(e.as_ref()),
            _ => None,
        })
    }
}

/// Validates a page of RPC ledgers against the previous cursor and parses them.
///
/// `expected` is the first ledger sequence the page must start with.
pub fn process_page(
    prev: Option<&Cursor>,
    expected: u32,
    page: &[LedgerInfo],
    watch: &WatchSet,
) -> Result<Vec<ParsedLedger>, LedgerError> {
    let mut out: Vec<ParsedLedger> = Vec::with_capacity(page.len());
    let mut next = expected;
    for info in page {
        if info.sequence != next {
            return Err(LedgerError::Sequence {
                expected: next,
                got: info.sequence,
            });
        }
        let lcm = LedgerCloseMeta::from_xdr_base64(
            &info.metadata_xdr,
            Limits {
                depth: XDR_DEPTH_LIMIT,
                len: info.metadata_xdr.len(),
            },
        )
        .map_err(|source| LedgerError::Xdr {
            sequence: info.sequence,
            source,
        })?;
        let parsed = parse_ledger(&lcm, watch)?;
        if parsed.cursor.ledger != info.sequence {
            return Err(LedgerError::Reported {
                reported: info.sequence,
                detail: format!("header sequence is {}", parsed.cursor.ledger),
            });
        }
        if !info
            .hash
            .eq_ignore_ascii_case(&hex::encode(parsed.cursor.hash))
        {
            return Err(LedgerError::Reported {
                reported: info.sequence,
                detail: format!("reported hash {} differs from header hash", info.hash),
            });
        }
        check_chain(prev, &out, &parsed)?;
        out.push(parsed);
        next = next.saturating_add(1);
    }
    Ok(out)
}

/// Validates and parses consecutive ledgers read from a data lake, starting at `expected`.
pub fn process_metas(
    prev: Option<&Cursor>,
    expected: u32,
    metas: &[LedgerCloseMeta],
    watch: &WatchSet,
) -> Result<Vec<ParsedLedger>, LedgerError> {
    let mut out: Vec<ParsedLedger> = Vec::with_capacity(metas.len());
    for lcm in metas {
        let next = expected.saturating_add(index_u32(out.len()));
        let parsed = parse_ledger(lcm, watch)?;
        if parsed.cursor.ledger != next {
            return Err(LedgerError::Sequence {
                expected: next,
                got: parsed.cursor.ledger,
            });
        }
        check_chain(prev, &out, &parsed)?;
        out.push(parsed);
    }
    Ok(out)
}

/// The ledger must name the hash of the one before it, if that one is known.
fn check_chain(
    prev: Option<&Cursor>,
    done: &[ParsedLedger],
    parsed: &ParsedLedger,
) -> Result<(), LedgerError> {
    match done.last().map(|p| &p.cursor).or(prev) {
        Some(p) if p.hash != parsed.prev_hash => Err(LedgerError::PrevHash {
            sequence: parsed.cursor.ledger,
            prev: p.ledger,
        }),
        _ => Ok(()),
    }
}

/// Verifies the header hash and extracts what the watch set needs.
pub fn parse_ledger(lcm: &LedgerCloseMeta, watch: &WatchSet) -> Result<ParsedLedger, LedgerError> {
    let entry = header_entry(lcm);
    let sequence = entry.header.ledger_seq;
    let computed = header_hash(entry).map_err(|source| LedgerError::Xdr { sequence, source })?;
    if computed != entry.hash.0 {
        return Err(LedgerError::HeaderHash {
            sequence,
            claimed: hex::encode(entry.hash.0),
            computed: hex::encode(computed),
        });
    }
    let raw_close = entry.header.scp_value.close_time.0;
    let close_time = i64::try_from(raw_close)
        .ok()
        .and_then(|s| DateTime::<Utc>::from_timestamp(s, 0))
        .ok_or(LedgerError::CloseTime {
            sequence,
            close_time: raw_close,
        })?;

    let mut out = Extract {
        watch,
        items: Vec::new(),
        uploads: HashMap::new(),
    };
    for (tx_index, (result, meta)) in transactions(lcm).into_iter().enumerate() {
        let tx = TxContext {
            tx_index: index_u32(tx_index),
            tx_hash: result.transaction_hash.0,
            tx_successful: matches!(
                result.result.result,
                TransactionResultResult::TxSuccess(_)
                    | TransactionResultResult::TxFeeBumpInnerSuccess(_)
            ),
        };
        out.transaction(&tx, meta);
    }

    Ok(ParsedLedger {
        cursor: Cursor {
            ledger: sequence,
            hash: computed,
            close_time,
        },
        prev_hash: entry.header.previous_ledger_hash.0,
        items: out.items,
        uploads: out.uploads,
    })
}

/// SHA-256 of the XDR-encoded header, which is how Stellar defines the ledger hash.
pub fn header_hash(entry: &LedgerHeaderHistoryEntry) -> Result<[u8; 32], stellar_xdr::Error> {
    let bytes = entry.header.to_xdr(Limits::none())?;
    Ok(Sha256::digest(bytes).into())
}

struct TxContext {
    tx_index: u32,
    tx_hash: [u8; 32],
    tx_successful: bool,
}

struct Extract<'a> {
    watch: &'a WatchSet,
    items: Vec<Item>,
    uploads: HashMap<[u8; 32], Vec<u8>>,
}

impl Extract<'_> {
    /// Walks one transaction in execution order. Event indexes count every event in the
    /// transaction (before filtering) in the order: before-all-txs, operations, after-tx,
    /// after-all-txs. An operation's events precede its state changes, so events from an
    /// upgrading call decode with the code that emitted them.
    fn transaction(&mut self, tx: &TxContext, meta: &TransactionMeta) {
        let mut idx: u32 = 0;
        match meta {
            TransactionMeta::V3(m) => {
                self.changes(&m.tx_changes_before);
                for e in m.soroban_meta.iter().flat_map(|s| s.events.iter()) {
                    self.event(tx, &mut idx, EventStage::Operation, Some(0), e);
                }
                for op in m.operations.iter() {
                    self.changes(&op.changes);
                }
                self.changes(&m.tx_changes_after);
            }
            TransactionMeta::V4(m) => {
                let staged = |want: TransactionEventStage| {
                    m.events
                        .iter()
                        .filter(move |e| e.stage == want)
                        .map(|e| &e.event)
                };
                for e in staged(TransactionEventStage::BeforeAllTxs) {
                    self.event(tx, &mut idx, EventStage::BeforeAllTxs, None, e);
                }
                self.changes(&m.tx_changes_before);
                for (i, op) in m.operations.iter().enumerate() {
                    for e in op.events.iter() {
                        self.event(tx, &mut idx, EventStage::Operation, Some(index_u32(i)), e);
                    }
                    self.changes(&op.changes);
                }
                self.changes(&m.tx_changes_after);
                for e in staged(TransactionEventStage::AfterTx) {
                    self.event(tx, &mut idx, EventStage::AfterTx, None, e);
                }
                for e in staged(TransactionEventStage::AfterAllTxs) {
                    self.event(tx, &mut idx, EventStage::AfterAllTxs, None, e);
                }
            }
            // Pre-Soroban metadata carries no contract events or contract state.
            TransactionMeta::V0(_) | TransactionMeta::V1(_) | TransactionMeta::V2(_) => {}
        }
    }

    fn event(
        &mut self,
        tx: &TxContext,
        idx: &mut u32,
        stage: EventStage,
        op_index: Option<u32>,
        ev: &ContractEvent,
    ) {
        let event_index = *idx;
        *idx = idx.saturating_add(1);
        let Some(contract) = ev.contract_id.as_ref().map(|c| c.0.0) else {
            return;
        };
        let event_type = match ev.type_ {
            ContractEventType::Contract => "contract",
            ContractEventType::System => "system",
            ContractEventType::Diagnostic => return,
        };
        if !self.watch.contracts.contains(&contract) {
            return;
        }
        self.items.push(Item::Event(Box::new(RawEvent {
            tx_index: tx.tx_index,
            event_index,
            op_index,
            stage,
            tx_hash: tx.tx_hash,
            tx_successful: tx.tx_successful,
            contract,
            event_type,
            event: ev.clone(),
        })));
    }

    fn changes(&mut self, changes: &LedgerEntryChanges) {
        // Each `Updated` follows a `State` holding the entry's previous value.
        let mut state: Option<&LedgerEntryData> = None;
        for change in changes.iter() {
            let (entry, kind) = match change {
                LedgerEntryChange::State(e) => {
                    state = Some(&e.data);
                    continue;
                }
                LedgerEntryChange::Created(e) => (e, Write::Created),
                LedgerEntryChange::Updated(e) => (e, Write::Updated),
                LedgerEntryChange::Restored(e) => (e, Write::Restored),
                LedgerEntryChange::Removed(_) => continue,
            };
            let prior = state.take();
            match &entry.data {
                LedgerEntryData::ContractData(d)
                    if d.durability == ContractDataDurability::Persistent =>
                {
                    match (&d.contract, &d.key, &d.val) {
                        (
                            ScAddress::Contract(id),
                            ScVal::LedgerKeyContractInstance,
                            ScVal::ContractInstance(inst),
                        ) if self.watch.contracts.contains(&id.0.0) => {
                            let before = kind.before(&inst.executable, || {
                                prior.and_then(|p| match p {
                                    LedgerEntryData::ContractData(pd) => match (&pd.key, &pd.val) {
                                        (
                                            ScVal::LedgerKeyContractInstance,
                                            ScVal::ContractInstance(pi),
                                        ) if pd.contract == d.contract => {
                                            Some(pi.executable.clone())
                                        }
                                        _ => None,
                                    },
                                    _ => None,
                                })
                            });
                            self.items.push(Item::Instance {
                                contract: id.0.0,
                                executable: inst.executable.clone(),
                                before,
                            });
                        }
                        (owner, ScVal::ExecutableTag(tag), val) => {
                            let key = (owner.to_string(), lossy(tag.as_slice()));
                            if self.watch.external_refs.contains(&key) {
                                let hash = tag_hash(val);
                                let before = kind.before(&hash, || {
                                    prior.and_then(|p| match p {
                                        LedgerEntryData::ContractData(pd)
                                            if pd.contract == d.contract && pd.key == d.key =>
                                        {
                                            Some(tag_hash(&pd.val))
                                        }
                                        _ => None,
                                    })
                                });
                                self.items.push(Item::TagValue {
                                    owner: key.0,
                                    tag: key.1,
                                    hash,
                                    before,
                                });
                            }
                        }
                        _ => {}
                    }
                }
                LedgerEntryData::ContractCode(code) => {
                    self.uploads.insert(code.hash.0, code.code.to_vec());
                }
                _ => {}
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Write {
    Created,
    Updated,
    Restored,
}

impl Write {
    /// The pre-image for this kind of write; a restore brings back the archived value.
    fn before<T: Clone>(self, now: &T, prior: impl FnOnce() -> Option<T>) -> Before<T> {
        match self {
            Write::Created => Before::Absent,
            Write::Restored => Before::Value(now.clone()),
            Write::Updated => prior().map_or(Before::Unknown, Before::Value),
        }
    }
}

fn tag_hash(val: &ScVal) -> Option<[u8; 32]> {
    match val {
        ScVal::Bytes(b) => <[u8; 32]>::try_from(b.as_slice()).ok(),
        _ => None,
    }
}

/// Executable tags are compared as text; they are short identifiers in practice.
pub fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn header_entry(lcm: &LedgerCloseMeta) -> &LedgerHeaderHistoryEntry {
    match lcm {
        LedgerCloseMeta::V0(m) => &m.ledger_header,
        LedgerCloseMeta::V1(m) => &m.ledger_header,
        LedgerCloseMeta::V2(m) => &m.ledger_header,
    }
}

/// Transactions in apply order with their results and metadata.
fn transactions(lcm: &LedgerCloseMeta) -> Vec<(&TransactionResultPair, &TransactionMeta)> {
    match lcm {
        LedgerCloseMeta::V0(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
        LedgerCloseMeta::V1(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
        LedgerCloseMeta::V2(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
    }
}

/// XDR arrays are bounded far below `u32::MAX`, so this never saturates in practice.
pub(crate) fn index_u32(i: usize) -> u32 {
    u32::try_from(i).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{ChainBuilder, FixtureTx, contract_event, ledger_info};
    use stellar_xdr::{Int128Parts, ScVal};

    const WATCHED: [u8; 32] = [7; 32];
    const OTHER: [u8; 32] = [8; 32];

    fn watched() -> WatchSet {
        WatchSet {
            contracts: HashSet::from([WATCHED]),
            ..Default::default()
        }
    }

    fn amount(n: u64) -> ScVal {
        ScVal::I128(Int128Parts { hi: 0, lo: n })
    }

    #[test]
    fn extracts_watched_events_with_stable_positions() {
        let mut chain = ChainBuilder::new(100, [0; 32]);
        let lcm = chain.ledger(vec![
            FixtureTx {
                hash: [1; 32],
                tx_events: vec![
                    (
                        TransactionEventStage::BeforeAllTxs,
                        contract_event(WATCHED, "fee", amount(100)),
                    ),
                    (
                        TransactionEventStage::AfterTx,
                        contract_event(WATCHED, "fee", amount(10)),
                    ),
                ],
                op_events: vec![
                    vec![contract_event(OTHER, "noise", ScVal::Void)],
                    vec![contract_event(WATCHED, "transfer", amount(5))],
                ],
                ..Default::default()
            },
            FixtureTx {
                hash: [2; 32],
                failed: true,
                tx_events: vec![(
                    TransactionEventStage::BeforeAllTxs,
                    contract_event(WATCHED, "fee", amount(1)),
                )],
                ..Default::default()
            },
        ]);
        let parsed = parse_ledger(&lcm, &watched()).unwrap();
        assert_eq!(parsed.cursor.ledger, 100);
        let events: Vec<&RawEvent> = parsed.events().collect();
        let got: Vec<_> = events
            .iter()
            .map(|e| {
                (
                    e.tx_index,
                    e.event_index,
                    e.op_index,
                    e.stage,
                    tide_decode::decode_generic(&e.event).name,
                    e.tx_successful,
                )
            })
            .collect();
        // The unwatched event at position 1 is skipped but still consumes its index.
        assert_eq!(
            got,
            vec![
                (
                    0,
                    0,
                    None,
                    EventStage::BeforeAllTxs,
                    Some("fee".into()),
                    true
                ),
                (
                    0,
                    2,
                    Some(1),
                    EventStage::Operation,
                    Some("transfer".into()),
                    true
                ),
                (0, 3, None, EventStage::AfterTx, Some("fee".into()), true),
                (
                    1,
                    0,
                    None,
                    EventStage::BeforeAllTxs,
                    Some("fee".into()),
                    false
                ),
            ]
        );
        assert_eq!(
            events[1].event,
            contract_event(WATCHED, "transfer", amount(5))
        );
        assert_eq!(events[1].tx_hash, [1; 32]);
        assert_eq!(events[1].contract, WATCHED);
    }

    #[test]
    fn orders_events_and_upgrades_within_a_transaction() {
        let mut chain = ChainBuilder::new(100, [0; 32]);
        let lcm = chain.ledger(vec![FixtureTx {
            hash: [1; 32],
            op_events: vec![
                vec![contract_event(WATCHED, "before", ScVal::Void)],
                vec![contract_event(WATCHED, "after", ScVal::Void)],
            ],
            op_changes: vec![
                vec![
                    crate::fixtures::code_upload([5; 32], b"wasm"),
                    crate::fixtures::instance_write(
                        WATCHED,
                        stellar_xdr::ContractExecutable::Wasm(stellar_xdr::Hash([5; 32])),
                    ),
                    // Unwatched contracts' instances are ignored.
                    crate::fixtures::instance_write(
                        OTHER,
                        stellar_xdr::ContractExecutable::StellarAsset,
                    ),
                ],
                vec![],
            ],
            ..Default::default()
        }]);
        let parsed = parse_ledger(&lcm, &watched()).unwrap();
        let kinds: Vec<&str> = parsed
            .items
            .iter()
            .map(|i| match i {
                Item::Event(_) => "event",
                Item::Instance { .. } => "instance",
                Item::TagValue { .. } => "tag",
            })
            .collect();
        assert_eq!(kinds, ["event", "instance", "event"]);
        assert_eq!(
            parsed.uploads.get(&[5; 32]).map(Vec::as_slice),
            Some(&b"wasm"[..])
        );
    }

    #[test]
    fn accepts_a_valid_chain_across_pages() {
        let mut chain = ChainBuilder::new(10, [0; 32]);
        let page1: Vec<_> = (0..3).map(|_| ledger_info(&chain.ledger(vec![]))).collect();
        let page2: Vec<_> = (0..2).map(|_| ledger_info(&chain.ledger(vec![]))).collect();
        let first = process_page(None, 10, &page1, &watched()).unwrap();
        let prev = first.last().map(|l| l.cursor.clone()).unwrap();
        let second = process_page(Some(&prev), 13, &page2, &watched()).unwrap();
        assert_eq!(second.last().unwrap().cursor.ledger, 14);
    }

    #[test]
    fn rejects_sequence_gaps() {
        let mut chain = ChainBuilder::new(10, [0; 32]);
        let a = ledger_info(&chain.ledger(vec![]));
        let _skipped = chain.ledger(vec![]);
        let c = ledger_info(&chain.ledger(vec![]));
        let err = process_page(None, 10, &[a, c], &watched()).unwrap_err();
        assert!(matches!(
            err,
            LedgerError::Sequence {
                expected: 11,
                got: 12
            }
        ));

        let mut chain = ChainBuilder::new(10, [0; 32]);
        let a = ledger_info(&chain.ledger(vec![]));
        let err = process_page(None, 9, &[a], &watched()).unwrap_err();
        assert!(matches!(
            err,
            LedgerError::Sequence {
                expected: 9,
                got: 10
            }
        ));
    }

    #[test]
    fn rejects_a_fork() {
        let mut chain = ChainBuilder::new(10, [0; 32]);
        let first =
            process_page(None, 10, &[ledger_info(&chain.ledger(vec![]))], &watched()).unwrap();
        let prev = first[0].cursor.clone();
        // Ledger 11 built on a different parent.
        let mut fork = ChainBuilder::new(11, [0xaa; 32]);
        let err = process_page(
            Some(&prev),
            11,
            &[ledger_info(&fork.ledger(vec![]))],
            &watched(),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            LedgerError::PrevHash {
                sequence: 11,
                prev: 10
            }
        ));
    }

    #[test]
    fn rejects_tampered_headers_and_reports() {
        let mut chain = ChainBuilder::new(10, [0; 32]);
        let mut lcm = chain.ledger(vec![]);
        if let LedgerCloseMeta::V2(m) = &mut lcm {
            m.ledger_header.header.total_coins += 1;
        }
        let err = process_page(None, 10, &[ledger_info(&lcm)], &watched()).unwrap_err();
        assert!(matches!(err, LedgerError::HeaderHash { sequence: 10, .. }));

        let mut chain = ChainBuilder::new(10, [0; 32]);
        let mut info = ledger_info(&chain.ledger(vec![]));
        info.hash = "00".repeat(32);
        let err = process_page(None, 10, &[info], &watched()).unwrap_err();
        assert!(matches!(err, LedgerError::Reported { reported: 10, .. }));

        let mut chain = ChainBuilder::new(10, [0; 32]);
        let mut info = ledger_info(&chain.ledger(vec![]));
        info.metadata_xdr = "not base64 xdr".into();
        let err = process_page(None, 10, &[info], &watched()).unwrap_err();
        assert!(matches!(err, LedgerError::Xdr { sequence: 10, .. }));
    }
}
