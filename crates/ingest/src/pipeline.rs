//! Second pass over parsed ledgers: tracks each watched contract's executable through
//! the page and decodes every event with the spec of the code that emitted it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use stellar_xdr::{ContractExecutable, Limits, WriteXdr};
use tide_core::{ContractAddress, Executable, TopicFilter};
use tide_decode::{ContractSpec, decode};
use tide_store::{ExecutableChange, NewEvent, WatchedContract};

use crate::ledger::{Before, Item, LedgerError, ParsedLedger, WatchSet, XDR_DEPTH_LIMIT, lossy};

/// Current executables of watched contracts and the CAP-85 tag values they use.
#[derive(Debug, Clone, Default)]
pub struct ExecState {
    pub contracts: HashMap<[u8; 32], Executable>,
    pub tags: HashMap<(String, String), Option<[u8; 32]>>,
    /// Registration topic filters; contracts absent here index every event.
    pub filters: HashMap<[u8; 32], Vec<TopicFilter>>,
}

impl ExecState {
    pub fn from_watched(watched: &[WatchedContract]) -> Self {
        let mut s = Self::default();
        for w in watched {
            if !w.topic_filters.is_empty() {
                s.filters
                    .insert(*w.contract.bytes(), w.topic_filters.clone());
            }
            let Some(exec) = &w.executable else { continue };
            if let Executable::ExternalRef { owner, tag, hash } = exec {
                s.tags.insert((owner.clone(), tag.clone()), *hash);
            }
            s.contracts.insert(*w.contract.bytes(), exec.clone());
        }
        s
    }

    /// The executable an instance names, resolving a CAP-85 reference from known tags.
    fn executable(&mut self, e: &ContractExecutable) -> Executable {
        match e {
            ContractExecutable::Wasm(h) => Executable::Wasm { hash: h.0 },
            ContractExecutable::StellarAsset => Executable::StellarAsset,
            ContractExecutable::ExternalRef(r) => {
                let key = (r.executable_owner.to_string(), lossy(r.tag.as_slice()));
                let hash = self.tags.get(&key).copied().flatten();
                self.tags.entry(key.clone()).or_insert(hash);
                Executable::ExternalRef {
                    owner: key.0,
                    tag: key.1,
                    hash,
                }
            }
        }
    }

    /// Points contracts that run `owner`'s `tag` at `hash`; returns them, sorted.
    fn repoint(
        &mut self,
        owner: &str,
        tag: &str,
        hash: Option<[u8; 32]>,
    ) -> Vec<([u8; 32], Executable)> {
        let mut affected: Vec<([u8; 32], Executable)> = Vec::new();
        for (c, e) in &self.contracts {
            if let Executable::ExternalRef {
                owner: o, tag: t, ..
            } = e
                && o == owner
                && t == tag
            {
                affected.push((
                    *c,
                    Executable::ExternalRef {
                        owner: o.clone(),
                        tag: t.clone(),
                        hash,
                    },
                ));
            }
        }
        affected.sort_by_key(|(c, _)| *c);
        for (c, e) in &affected {
            self.contracts.insert(*c, e.clone());
        }
        affected
    }

    /// Turns the state after `ledgers` into the state before them, using the pre-images
    /// of instance and tag writes. A write without a pre-image leaves the value as is.
    pub fn rewind(&mut self, ledgers: &[ParsedLedger]) {
        let items: Vec<&Item> = ledgers.iter().flat_map(|l| &l.items).collect();
        for item in items.into_iter().rev() {
            match item {
                Item::Instance {
                    contract,
                    before: Before::Value(e),
                    ..
                } => {
                    let exec = self.executable(e);
                    self.contracts.insert(*contract, exec);
                }
                Item::Instance {
                    contract,
                    before: Before::Absent,
                    ..
                } => {
                    // Not deployed yet: it cannot have emitted earlier events.
                    self.contracts.insert(*contract, Executable::Missing);
                }
                Item::TagValue {
                    owner, tag, before, ..
                } => {
                    let h = match before {
                        Before::Value(h) => *h,
                        Before::Absent => None,
                        Before::Unknown => continue,
                    };
                    self.tags.insert((owner.clone(), tag.clone()), h);
                    self.repoint(owner, tag, h);
                }
                _ => {}
            }
        }
    }

    pub fn watch_set(&self, watched: &[WatchedContract]) -> WatchSet {
        WatchSet {
            contracts: watched.iter().map(|w| *w.contract.bytes()).collect(),
            external_refs: self.tags.keys().cloned().collect(),
        }
    }
}

/// External refs that appear in the page but whose tag value is not yet known.
pub fn unresolved_refs(ledgers: &[ParsedLedger], state: &ExecState) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for item in ledgers.iter().flat_map(|l| &l.items) {
        if let Item::Instance {
            executable: ContractExecutable::ExternalRef(r),
            ..
        } = item
        {
            let key = (r.executable_owner.to_string(), lossy(r.tag.as_slice()));
            if !state.tags.contains_key(&key) && !out.contains(&key) {
                out.push(key);
            }
        }
    }
    out
}

/// Every wasm hash whose spec may be needed to decode the page.
pub fn needed_hashes(ledgers: &[ParsedLedger], state: &ExecState) -> HashSet<[u8; 32]> {
    let mut out: HashSet<[u8; 32]> = state
        .contracts
        .values()
        .filter_map(Executable::wasm_hash)
        .collect();
    out.extend(state.tags.values().flatten());
    for item in ledgers.iter().flat_map(|l| &l.items) {
        match item {
            Item::Instance {
                executable: ContractExecutable::Wasm(h),
                ..
            } => {
                out.insert(h.0);
            }
            Item::TagValue { hash: Some(h), .. } => {
                out.insert(*h);
            }
            _ => {}
        }
    }
    out
}

/// Decodes the page's events and returns them with the executable changes, in order.
pub fn decode_page(
    ledgers: &[ParsedLedger],
    state: &mut ExecState,
    specs: &HashMap<[u8; 32], Arc<ContractSpec>>,
) -> Result<(Vec<NewEvent>, Vec<ExecutableChange>), LedgerError> {
    let mut events = Vec::new();
    let mut changes = Vec::new();
    for ledger in ledgers {
        let seq = ledger.cursor.ledger;
        for item in &ledger.items {
            match item {
                Item::Event(raw) => {
                    let wasm_hash = state
                        .contracts
                        .get(&raw.contract)
                        .and_then(Executable::wasm_hash);
                    let spec = wasm_hash.and_then(|h| specs.get(&h)).map(Arc::as_ref);
                    let d = decode(&raw.event, spec);
                    if let Some(filters) = state.filters.get(&raw.contract) {
                        let topics = d.topics.as_array().map(Vec::as_slice).unwrap_or_default();
                        if !TopicFilter::any_matches(filters, topics) {
                            continue;
                        }
                    }
                    let event_xdr =
                        raw.event
                            .to_xdr(Limits::depth(XDR_DEPTH_LIMIT))
                            .map_err(|source| LedgerError::Xdr {
                                sequence: seq,
                                source,
                            })?;
                    events.push(NewEvent {
                        ledger: seq,
                        tx_index: raw.tx_index,
                        event_index: raw.event_index,
                        op_index: raw.op_index,
                        stage: raw.stage,
                        contract_id: ContractAddress::from_bytes(raw.contract),
                        tx_hash: raw.tx_hash,
                        tx_successful: raw.tx_successful,
                        close_time: ledger.cursor.close_time,
                        event_type: raw.event_type,
                        name: d.name,
                        topics: d.topics,
                        data: d.data,
                        event_xdr,
                        wasm_hash,
                        decode_mode: d.mode.as_str(),
                        fields: d.fields,
                        spec_event: d.spec_event,
                    });
                }
                Item::Instance {
                    contract,
                    executable,
                    ..
                } => {
                    let exec = state.executable(executable);
                    // Instance writes also happen on storage updates; record real changes only.
                    if state.contracts.get(contract) != Some(&exec) {
                        state.contracts.insert(*contract, exec.clone());
                        changes.push(ExecutableChange {
                            contract: ContractAddress::from_bytes(*contract),
                            executable: exec,
                            ledger: seq,
                        });
                    }
                }
                Item::TagValue {
                    owner, tag, hash, ..
                } => {
                    let key = (owner.clone(), tag.clone());
                    if state.tags.get(&key) == Some(hash) {
                        continue;
                    }
                    state.tags.insert(key, *hash);
                    for (c, exec) in state.repoint(owner, tag, *hash) {
                        state.contracts.insert(c, exec.clone());
                        changes.push(ExecutableChange {
                            contract: ContractAddress::from_bytes(c),
                            executable: exec,
                            ledger: seq,
                        });
                    }
                }
            }
        }
    }
    Ok((events, changes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{ChainBuilder, FixtureTx, code_upload, instance_write, tag_write};
    use crate::ledger::parse_ledger;
    use serde_json::Value;
    use stellar_xdr::{
        ContractEvent, ContractExecutableExternalRef, Hash, ReadXdr, ScAddress, ScString,
    };

    const V1: &[u8] = include_bytes!("../../decode/tests/data/events_v1.wasm");
    const V2: &[u8] = include_bytes!("../../decode/tests/data/events_v2.wasm");
    const OWNER: [u8; 32] = [0x0e; 32];

    struct Fx {
        contract: [u8; 32],
        v1_hash: [u8; 32],
        v2_hash: [u8; 32],
        v1_events: Vec<ContractEvent>,
        v2_events: Vec<ContractEvent>,
        specs: HashMap<[u8; 32], Arc<ContractSpec>>,
    }

    fn fx() -> Fx {
        let j: Value =
            serde_json::from_str(include_str!("../../decode/tests/data/events.json")).unwrap();
        let hash = |k: &str| -> [u8; 32] {
            hex::decode(j[k].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap()
        };
        let events = |k: &str| -> Vec<ContractEvent> {
            j[k].as_array()
                .unwrap()
                .iter()
                .map(|e| {
                    ContractEvent::from_xdr_base64(e.as_str().unwrap(), Limits::none()).unwrap()
                })
                .collect()
        };
        let contract: ContractAddress = j["contract_id"].as_str().unwrap().parse().unwrap();
        let (v1_hash, v2_hash) = (hash("v1_wasm_hash"), hash("v2_wasm_hash"));
        let specs = HashMap::from([
            (v1_hash, Arc::new(ContractSpec::from_wasm(V1).unwrap())),
            (v2_hash, Arc::new(ContractSpec::from_wasm(V2).unwrap())),
        ]);
        Fx {
            contract: *contract.bytes(),
            v1_hash,
            v2_hash,
            v1_events: events("v1_events"),
            v2_events: events("v2_events"),
            specs,
        }
    }

    fn watched(contract: [u8; 32], exec: Executable) -> Vec<WatchedContract> {
        vec![WatchedContract {
            contract: ContractAddress::from_bytes(contract),
            executable: Some(exec),
            executable_ledger: Some(1),
            topic_filters: Vec::new(),
        }]
    }

    fn parse(state: &ExecState, w: &[WatchedContract], txs: Vec<FixtureTx>) -> Vec<ParsedLedger> {
        let mut chain = ChainBuilder::new(200, [0; 32]);
        vec![parse_ledger(&chain.ledger(txs), &state.watch_set(w)).unwrap()]
    }

    #[test]
    fn upgrade_mid_transaction_switches_spec_for_later_events() {
        let f = fx();
        let w = watched(f.contract, Executable::Wasm { hash: f.v1_hash });
        let mut state = ExecState::from_watched(&w);
        let ledgers = parse(
            &state,
            &w,
            vec![FixtureTx {
                hash: [1; 32],
                op_events: vec![f.v1_events.clone(), vec![], f.v2_events.clone()],
                op_changes: vec![
                    // Storage-only instance write: same executable, not an upgrade.
                    vec![instance_write(
                        f.contract,
                        ContractExecutable::Wasm(Hash(f.v1_hash)),
                    )],
                    vec![
                        code_upload(f.v2_hash, V2),
                        instance_write(f.contract, ContractExecutable::Wasm(Hash(f.v2_hash))),
                    ],
                ],
                ..Default::default()
            }],
        );
        assert!(needed_hashes(&ledgers, &state).contains(&f.v2_hash));
        assert_eq!(
            ledgers[0].uploads.get(&f.v2_hash).map(Vec::as_slice),
            Some(V2)
        );

        let (events, changes) = decode_page(&ledgers, &mut state, &f.specs).unwrap();
        let got: Vec<_> = events
            .iter()
            .map(|e| (e.decode_mode, e.spec_event.as_deref(), e.wasm_hash))
            .collect();
        let v1 = Some(f.v1_hash);
        assert_eq!(
            got,
            vec![
                ("spec", Some("Transfer"), v1),
                ("spec", Some("Transfer"), v1),
                ("spec", Some("ConfigSet"), v1),
                ("spec", Some("Pair"), v1),
                ("token", None, v1),
                ("generic", None, v1),
                ("spec", Some("TransferV2"), Some(f.v2_hash)),
            ]
        );
        assert_eq!(
            changes,
            vec![ExecutableChange {
                contract: ContractAddress::from_bytes(f.contract),
                executable: Executable::Wasm { hash: f.v2_hash },
                ledger: 200,
            }]
        );
    }

    #[test]
    fn external_ref_follows_its_tag_entry() {
        let f = fx();
        let owner = ScAddress::Contract(stellar_xdr::ContractId(Hash(OWNER))).to_string();
        let exec = Executable::ExternalRef {
            owner: owner.clone(),
            tag: "events".into(),
            hash: Some(f.v1_hash),
        };
        let w = watched(f.contract, exec);
        let mut state = ExecState::from_watched(&w);
        let ledgers = parse(
            &state,
            &w,
            vec![FixtureTx {
                hash: [1; 32],
                op_events: vec![vec![f.v1_events[0].clone()], vec![], f.v2_events.clone()],
                op_changes: vec![
                    vec![],
                    // An unrelated tag is ignored; ours is re-pointed at v2.
                    vec![
                        tag_write(OWNER, "other", [9; 32]),
                        tag_write(OWNER, "events", f.v2_hash),
                    ],
                ],
                ..Default::default()
            }],
        );
        let (events, changes) = decode_page(&ledgers, &mut state, &f.specs).unwrap();
        assert_eq!(events[0].spec_event.as_deref(), Some("Transfer"));
        assert_eq!(events[1].spec_event.as_deref(), Some("TransferV2"));
        assert_eq!(events[1].wasm_hash, Some(f.v2_hash));
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].executable.wasm_hash(), Some(f.v2_hash));
    }

    #[test]
    fn registration_topic_filters_drop_non_matching_events() {
        let f = fx();
        let mut w = watched(f.contract, Executable::Wasm { hash: f.v1_hash });
        // Only ConfigSet (topics "cfg", "set", version) and the legacy mint.
        w[0].topic_filters =
            serde_json::from_value(serde_json::json!([["cfg", "set", "*"], ["mint", "**"]]))
                .unwrap();
        let mut state = ExecState::from_watched(&w);
        let ledgers = parse(
            &state,
            &w,
            vec![FixtureTx {
                hash: [1; 32],
                op_events: vec![f.v1_events.clone()],
                ..Default::default()
            }],
        );
        let (events, _) = decode_page(&ledgers, &mut state, &f.specs).unwrap();
        let got: Vec<_> = events
            .iter()
            .map(|e| (e.event_index, e.name.as_deref()))
            .collect();
        // Indexes keep their unfiltered positions.
        assert_eq!(got, vec![(2, Some("cfg")), (4, Some("mint"))]);
    }

    #[test]
    fn switching_to_an_unknown_external_ref_is_reported_for_resolution() {
        let f = fx();
        let w = watched(f.contract, Executable::Wasm { hash: f.v1_hash });
        let state = ExecState::from_watched(&w);
        let r = ContractExecutableExternalRef {
            executable_owner: ScAddress::Contract(stellar_xdr::ContractId(Hash(OWNER))),
            tag: ScString("events".try_into().unwrap()),
        };
        let ledgers = parse(
            &state,
            &w,
            vec![FixtureTx {
                hash: [1; 32],
                op_changes: vec![vec![instance_write(
                    f.contract,
                    ContractExecutable::ExternalRef(r),
                )]],
                ..Default::default()
            }],
        );
        let refs = unresolved_refs(&ledgers, &state);
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].1, "events");
    }
}
