//! Synthetic, correctly hashed ledger chains for tests (feature `fixtures`).

use stellar_xdr::{
    ContractCodeEntry, ContractCodeEntryExt, ContractDataDurability, ContractDataEntry,
    ContractEvent, ContractEventBody, ContractEventType, ContractEventV0, ContractExecutable,
    ContractId, ExtensionPoint, Hash, LedgerCloseMeta, LedgerCloseMetaV2, LedgerEntry,
    LedgerEntryChange, LedgerEntryData, LedgerEntryExt, LedgerHeaderHistoryEntry, LedgerKey,
    LedgerKeyContractCode, LedgerKeyContractData, Limits, OperationMetaV2, ScAddress, ScBytes,
    ScContractInstance, ScString, ScSymbol, ScVal, TimePoint, TransactionEvent,
    TransactionEventStage, TransactionMeta, TransactionMetaV4, TransactionResult,
    TransactionResultMetaV1, TransactionResultPair, TransactionResultResult, VecM, WriteXdr,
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
    /// Ledger entry changes per operation, applied after that operation's events.
    pub op_changes: Vec<Vec<LedgerEntryChange>>,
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
    let n_ops = tx.op_events.len().max(tx.op_changes.len());
    let mut op_events = tx.op_events.into_iter();
    let mut op_changes = tx.op_changes.into_iter();
    let operations: Vec<OperationMetaV2> = (0..n_ops)
        .map(|_| OperationMetaV2 {
            events: op_events
                .next()
                .unwrap_or_default()
                .try_into()
                .unwrap_or_default(),
            changes: stellar_xdr::LedgerEntryChanges(
                op_changes
                    .next()
                    .unwrap_or_default()
                    .try_into()
                    .unwrap_or_default(),
            ),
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

fn entry(data: LedgerEntryData) -> LedgerEntry {
    LedgerEntry {
        last_modified_ledger_seq: 0,
        data,
        ext: LedgerEntryExt::V0,
    }
}

/// A contract's instance entry data.
pub fn instance_data(contract: [u8; 32], executable: ContractExecutable) -> LedgerEntryData {
    LedgerEntryData::ContractData(ContractDataEntry {
        ext: ExtensionPoint::V0,
        contract: ScAddress::Contract(ContractId(Hash(contract))),
        key: ScVal::LedgerKeyContractInstance,
        durability: ContractDataDurability::Persistent,
        val: ScVal::ContractInstance(ScContractInstance {
            executable,
            storage: None,
        }),
    })
}

pub fn instance_key(contract: [u8; 32]) -> LedgerKey {
    LedgerKey::ContractData(LedgerKeyContractData {
        contract: ScAddress::Contract(ContractId(Hash(contract))),
        key: ScVal::LedgerKeyContractInstance,
        durability: ContractDataDurability::Persistent,
    })
}

/// Uploaded wasm entry data; the hash is supplied, as the network computes it.
pub fn code_data(hash: [u8; 32], wasm: &[u8]) -> LedgerEntryData {
    LedgerEntryData::ContractCode(ContractCodeEntry {
        ext: ContractCodeEntryExt::V0,
        hash: Hash(hash),
        code: wasm.to_vec().try_into().unwrap_or_default(),
    })
}

pub fn code_key(hash: [u8; 32]) -> LedgerKey {
    LedgerKey::ContractCode(LedgerKeyContractCode { hash: Hash(hash) })
}

/// Writes a contract's instance with the given executable (deploy or upgrade).
pub fn instance_write(contract: [u8; 32], executable: ContractExecutable) -> LedgerEntryChange {
    LedgerEntryChange::Updated(entry(instance_data(contract, executable)))
}

/// Uploads wasm.
pub fn code_upload(hash: [u8; 32], wasm: &[u8]) -> LedgerEntryChange {
    LedgerEntryChange::Created(entry(code_data(hash, wasm)))
}

/// Writes a CAP-85 executable tag entry in `owner`'s storage.
pub fn tag_write(owner: [u8; 32], tag: &str, hash: [u8; 32]) -> LedgerEntryChange {
    LedgerEntryChange::Updated(entry(LedgerEntryData::ContractData(ContractDataEntry {
        ext: ExtensionPoint::V0,
        contract: ScAddress::Contract(ContractId(Hash(owner))),
        key: ScVal::ExecutableTag(ScString(tag.try_into().unwrap_or_default())),
        durability: ContractDataDurability::Persistent,
        val: ScVal::Bytes(ScBytes(hash.to_vec().try_into().unwrap_or_default())),
    })))
}

/// An upgrade as the network records it: the old instance (`State`), then the new one.
pub fn instance_upgrade(
    contract: [u8; 32],
    old: ContractExecutable,
    new: ContractExecutable,
) -> Vec<LedgerEntryChange> {
    vec![
        LedgerEntryChange::State(entry(instance_data(contract, old))),
        LedgerEntryChange::Updated(entry(instance_data(contract, new))),
    ]
}

/// A contract deployment.
pub fn instance_create(contract: [u8; 32], executable: ContractExecutable) -> LedgerEntryChange {
    LedgerEntryChange::Created(entry(instance_data(contract, executable)))
}

/// Writes `ledgers` (consecutive) to `dir` in the Galexie layout, with its manifest.
pub fn write_lake(
    dir: &std::path::Path,
    passphrase: &str,
    ledgers: &[LedgerCloseMeta],
    per_batch: u32,
    per_partition: u32,
) {
    use crate::datalake::{Manifest, encode_batch};
    let manifest = Manifest {
        network_passphrase: passphrase.into(),
        compression: "zstd".into(),
        ledgers_per_batch: per_batch,
        batches_per_partition: per_partition,
    };
    let seq = |l: &LedgerCloseMeta| match l {
        LedgerCloseMeta::V0(m) => m.ledger_header.header.ledger_seq,
        LedgerCloseMeta::V1(m) => m.ledger_header.header.ledger_seq,
        LedgerCloseMeta::V2(m) => m.ledger_header.header.ledger_seq,
    };
    let _ = std::fs::create_dir_all(dir);
    let config = serde_json::json!({
        "networkPassphrase": passphrase, "version": "1.0", "compression": "zstd",
        "ledgersPerBatch": per_batch, "batchesPerPartition": per_partition,
    });
    let _ = std::fs::write(dir.join(".config.json"), config.to_string());
    let mut batches: std::collections::BTreeMap<u32, Vec<LedgerCloseMeta>> = Default::default();
    for l in ledgers {
        batches
            .entry(manifest.batch_start(seq(l)))
            .or_default()
            .push(l.clone());
    }
    for (start, ls) in batches {
        let first = ls.first().map(seq).unwrap_or(start);
        let end = first + ls.len() as u32 - 1;
        let batch = stellar_xdr::LedgerCloseMetaBatch {
            start_sequence: first,
            end_sequence: end,
            ledger_close_metas: ls.try_into().unwrap_or_default(),
        };
        let path = dir.join(manifest.key(start));
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(path, encode_batch(&batch).unwrap_or_default());
    }
}
