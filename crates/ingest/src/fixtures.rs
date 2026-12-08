//! Synthetic, correctly hashed ledger chains for tests (feature `fixtures`).

use stellar_xdr::{
    ContractEvent, ContractEventBody, ContractEventType, ContractEventV0, ContractId,
    ExtensionPoint, Hash, LedgerCloseMeta, LedgerCloseMetaV2, LedgerHeaderHistoryEntry, Limits,
    OperationMetaV2, ScSymbol, ScVal, TimePoint, TransactionEvent, TransactionEventStage,
    TransactionMeta, TransactionMetaV4, TransactionResult, TransactionResultMetaV1,
    TransactionResultPair, TransactionResultResult, VecM, WriteXdr,
};

use crate::ledger::header_hash;
use crate::rpc::LedgerInfo;

/// One transaction's worth of events.
#[derive(Debug, Clone, Default)]
pub struct FixtureTx {
    pub hash: [u8; 32],
    pub failed: bool,
    /// Events per operation.
    pub op_events: Vec<Vec<ContractEvent>>,
    /// Transaction-level events with their stage.
    pub tx_events: Vec<(TransactionEventStage, ContractEvent)>,
}

/// Builds consecutive ledgers whose hashes chain.
pub struct ChainBuilder {
    next_seq: u32,
    prev_hash: [u8; 32],
    close_time: u64,
}

impl ChainBuilder {
    pub fn new(start_seq: u32, prev_hash: [u8; 32]) -> Self {
        Self {
            next_seq: start_seq,
            prev_hash,
            close_time: 1_765_000_000 + u64::from(start_seq) * 5,
        }
    }

    pub fn next_seq(&self) -> u32 {
        self.next_seq
    }

    pub fn ledger(&mut self, txs: Vec<FixtureTx>) -> LedgerCloseMeta {
        let mut entry = LedgerHeaderHistoryEntry::default();
        entry.header.ledger_seq = self.next_seq;
        entry.header.previous_ledger_hash = Hash(self.prev_hash);
        entry.header.scp_value.close_time = TimePoint(self.close_time);
        entry.hash = Hash(header_hash(&entry).unwrap_or_default());

        let tx_processing: Vec<TransactionResultMetaV1> = txs.into_iter().map(tx_meta).collect();
        let lcm = LedgerCloseMeta::V2(LedgerCloseMetaV2 {
            ledger_header: entry.clone(),
            tx_processing: tx_processing.try_into().unwrap_or_default(),
            ..Default::default()
        });

        self.prev_hash = entry.hash.0;
        self.next_seq += 1;
        self.close_time += 5;
        lcm
    }
}

fn tx_meta(tx: FixtureTx) -> TransactionResultMetaV1 {
    let operations: Vec<OperationMetaV2> = tx
        .op_events
        .into_iter()
        .map(|events| OperationMetaV2 {
            events: events.try_into().unwrap_or_default(),
            ..Default::default()
        })
        .collect();
    let events: Vec<TransactionEvent> = tx
        .tx_events
        .into_iter()
        .map(|(stage, event)| TransactionEvent { stage, event })
        .collect();
    let result = if tx.failed {
        TransactionResultResult::TxFailed(VecM::default())
    } else {
        TransactionResultResult::TxSuccess(VecM::default())
    };
    TransactionResultMetaV1 {
        result: TransactionResultPair {
            transaction_hash: Hash(tx.hash),
            result: TransactionResult {
                result,
                ..Default::default()
            },
        },
        tx_apply_processing: TransactionMeta::V4(TransactionMetaV4 {
            operations: operations.try_into().unwrap_or_default(),
            events: events.try_into().unwrap_or_default(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A contract event with a symbol first topic.
pub fn contract_event(contract: [u8; 32], name: &str, data: ScVal) -> ContractEvent {
    let topic = ScSymbol(name.try_into().unwrap_or_default());
    ContractEvent {
        ext: ExtensionPoint::V0,
        contract_id: Some(ContractId(Hash(contract))),
        type_: ContractEventType::Contract,
        body: ContractEventBody::V0(ContractEventV0 {
            topics: vec![ScVal::Symbol(topic)].try_into().unwrap_or_default(),
            data,
        }),
    }
}

/// Wraps a ledger the way `getLedgers` returns it.
pub fn ledger_info(lcm: &LedgerCloseMeta) -> LedgerInfo {
    let (sequence, hash) = match lcm {
        LedgerCloseMeta::V0(m) => (m.ledger_header.header.ledger_seq, m.ledger_header.hash.0),
        LedgerCloseMeta::V1(m) => (m.ledger_header.header.ledger_seq, m.ledger_header.hash.0),
        LedgerCloseMeta::V2(m) => (m.ledger_header.header.ledger_seq, m.ledger_header.hash.0),
    };
    LedgerInfo {
        hash: hex::encode(hash),
        sequence,
        metadata_xdr: lcm.to_xdr_base64(Limits::none()).unwrap_or_default(),
    }
}
