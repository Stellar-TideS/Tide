//! Parses `LedgerCloseMeta` into events and checks that ledgers chain correctly.
//!
//! RPC output is untrusted: every header hash is recomputed, and each ledger must
//! name the previous ledger's hash. Event positions are assigned before filtering,
//! so an event keeps the same id no matter which contracts are watched.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use stellar_xdr::{
    ContractEvent, ContractEventType, LedgerCloseMeta, LedgerHeaderHistoryEntry, Limits, ReadXdr,
    TransactionEventStage, TransactionMeta, TransactionResultPair, TransactionResultResult,
    WriteXdr,
};
use tide_core::{ContractAddress, EventStage};
use tide_store::{Cursor, NewEvent};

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

/// A verified ledger and the watched events it contains.
#[derive(Debug, Clone)]
pub struct ParsedLedger {
    pub cursor: Cursor,
    pub prev_hash: [u8; 32],
    pub events: Vec<NewEvent>,
}

/// Validates a page of RPC ledgers against the previous cursor and parses them.
///
/// `expected` is the first ledger sequence the page must start with.
pub fn process_page(
    prev: Option<&Cursor>,
    expected: u32,
    page: &[LedgerInfo],
    watched: &HashSet<[u8; 32]>,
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
        let parsed = parse_ledger(&lcm, watched)?;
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
        let prev_cursor = out.last().map(|p| &p.cursor).or(prev);
        if let Some(p) = prev_cursor
            && p.hash != parsed.prev_hash
        {
            return Err(LedgerError::PrevHash {
                sequence: info.sequence,
                prev: p.ledger,
            });
        }
        out.push(parsed);
        next = next.saturating_add(1);
    }
    Ok(out)
}

/// Verifies the header hash and extracts events from watched contracts.
pub fn parse_ledger(
    lcm: &LedgerCloseMeta,
    watched: &HashSet<[u8; 32]>,
) -> Result<ParsedLedger, LedgerError> {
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

    let mut events = Vec::new();
    for (tx_index, (result, meta)) in transactions(lcm).into_iter().enumerate() {
        let tx_successful = matches!(
            result.result.result,
            TransactionResultResult::TxSuccess(_)
                | TransactionResultResult::TxFeeBumpInnerSuccess(_)
        );
        for (event_index, (stage, op_index, ev)) in tx_events(meta).into_iter().enumerate() {
            let Some(contract) = ev.contract_id.as_ref().map(|c| c.0.0) else {
                continue;
            };
            let event_type = match ev.type_ {
                ContractEventType::Contract => "contract",
                ContractEventType::System => "system",
                ContractEventType::Diagnostic => continue,
            };
            if !watched.contains(&contract) {
                continue;
            }
            let decoded = tide_decode::decode_generic(ev);
            let event_xdr = ev
                .to_xdr(Limits::depth(XDR_DEPTH_LIMIT))
                .map_err(|source| LedgerError::Xdr { sequence, source })?;
            events.push(NewEvent {
                ledger: sequence,
                tx_index: index_u32(tx_index),
                event_index: index_u32(event_index),
                op_index,
                stage,
                contract_id: ContractAddress::from_bytes(contract),
                tx_hash: result.transaction_hash.0,
                tx_successful,
                close_time,
                event_type,
                name: decoded.name,
                topics: decoded.topics,
                data: decoded.data,
                event_xdr,
                wasm_hash: None,
                decode_mode: decoded.mode.as_str(),
            });
        }
    }

    Ok(ParsedLedger {
        cursor: Cursor {
            ledger: sequence,
            hash: computed,
            close_time,
        },
        prev_hash: entry.header.previous_ledger_hash.0,
        events,
    })
}

/// SHA-256 of the XDR-encoded header, which is how Stellar defines the ledger hash.
pub fn header_hash(entry: &LedgerHeaderHistoryEntry) -> Result<[u8; 32], stellar_xdr::Error> {
    let bytes = entry.header.to_xdr(Limits::none())?;
    Ok(Sha256::digest(bytes).into())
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

/// All events of a transaction in canonical order: fee events charged before
/// any transaction, operation events by operation, then after-tx and after-all-txs events.
fn tx_events(meta: &TransactionMeta) -> Vec<(EventStage, Option<u32>, &ContractEvent)> {
    match meta {
        TransactionMeta::V3(m) => m
            .soroban_meta
            .iter()
            .flat_map(|s| s.events.iter())
            .map(|e| (EventStage::Operation, Some(0), e))
            .collect(),
        TransactionMeta::V4(m) => {
            let staged = |want: TransactionEventStage, stage: EventStage| {
                m.events
                    .iter()
                    .filter(move |e| e.stage == want)
                    .map(move |e| (stage, None, &e.event))
            };
            let ops = m.operations.iter().enumerate().flat_map(|(i, op)| {
                op.events
                    .iter()
                    .map(move |e| (EventStage::Operation, Some(index_u32(i)), e))
            });
            staged(
                TransactionEventStage::BeforeAllTxs,
                EventStage::BeforeAllTxs,
            )
            .chain(ops)
            .chain(staged(TransactionEventStage::AfterTx, EventStage::AfterTx))
            .chain(staged(
                TransactionEventStage::AfterAllTxs,
                EventStage::AfterAllTxs,
            ))
            .collect()
        }
        TransactionMeta::V0(_) | TransactionMeta::V1(_) | TransactionMeta::V2(_) => Vec::new(),
    }
}

/// XDR arrays are bounded far below `u32::MAX`, so this never saturates in practice.
fn index_u32(i: usize) -> u32 {
    u32::try_from(i).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{ChainBuilder, FixtureTx, contract_event, ledger_info};
    use serde_json::json;
    use stellar_xdr::{Int128Parts, ScVal};

    const WATCHED: [u8; 32] = [7; 32];
    const OTHER: [u8; 32] = [8; 32];

    fn watched() -> HashSet<[u8; 32]> {
        HashSet::from([WATCHED])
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
        let got: Vec<_> = parsed
            .events
            .iter()
            .map(|e| {
                (
                    e.tx_index,
                    e.event_index,
                    e.op_index,
                    e.stage,
                    e.name.as_deref(),
                    e.tx_successful,
                )
            })
            .collect();
        // The unwatched event at position 1 is skipped but still consumes its index.
        assert_eq!(
            got,
            vec![
                (0, 0, None, EventStage::BeforeAllTxs, Some("fee"), true),
                (0, 2, Some(1), EventStage::Operation, Some("transfer"), true),
                (0, 3, None, EventStage::AfterTx, Some("fee"), true),
                (1, 0, None, EventStage::BeforeAllTxs, Some("fee"), false),
            ]
        );
        assert_eq!(parsed.events[1].data, json!("5"));
        assert_eq!(parsed.events[1].tx_hash, [1; 32]);
        assert_eq!(
            parsed.events[1].contract_id,
            ContractAddress::from_bytes(WATCHED)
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
