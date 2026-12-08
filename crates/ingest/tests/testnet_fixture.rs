//! Parses two real consecutive testnet ledgers and cross-checks against RPC `getEvents`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{HashMap, HashSet};

use serde::Deserialize;
use tide_core::ContractAddress;
use tide_ingest::ledger::{WatchSet, process_page};
use tide_ingest::rpc::LedgerInfo;

#[derive(Deserialize)]
struct Envelope {
    result: Page,
}

#[derive(Deserialize)]
struct Page {
    ledgers: Vec<LedgerInfo>,
}

#[derive(Deserialize)]
struct Expected {
    events_by_contract: HashMap<String, usize>,
    tx_hashes: Vec<String>,
}

#[test]
fn real_testnet_ledgers_match_get_events() {
    let page: Envelope = serde_json::from_str(include_str!("data/testnet-ledgers.json")).unwrap();
    let expected: Expected =
        serde_json::from_str(include_str!("data/testnet-expected.json")).unwrap();

    let contracts: HashSet<[u8; 32]> = expected
        .events_by_contract
        .keys()
        .map(|c| *c.parse::<ContractAddress>().unwrap().bytes())
        .collect();
    let first = page.result.ledgers[0].sequence;
    let watch = WatchSet {
        contracts,
        ..Default::default()
    };
    let ledgers = process_page(None, first, &page.result.ledgers, &watch).unwrap();
    assert_eq!(ledgers.len(), 2);

    let mut by_contract: HashMap<String, usize> = HashMap::new();
    let mut tx_hashes = HashSet::new();
    for e in ledgers.iter().flat_map(|l| l.events()) {
        *by_contract
            .entry(ContractAddress::from_bytes(e.contract).to_string())
            .or_default() += 1;
        tx_hashes.insert(hex::encode(e.tx_hash));
    }
    assert_eq!(by_contract, expected.events_by_contract);
    assert_eq!(
        tx_hashes,
        expected.tx_hashes.into_iter().collect::<HashSet<_>>()
    );

    // Positions are unique within the page.
    let mut seen = HashSet::new();
    for l in &ledgers {
        for e in l.events() {
            assert!(seen.insert((l.cursor.ledger, e.tx_index, e.event_index)));
        }
    }
}
