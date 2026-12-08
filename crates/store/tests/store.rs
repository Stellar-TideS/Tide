#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use chrono::{TimeZone, Utc};
use serde_json::json;
use tide_core::{ContractAddress, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{Cursor, NewEvent, PARTITION_SIZE, StoreError};

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn cursor(ledger: u32) -> Cursor {
    Cursor {
        ledger,
        hash: [ledger as u8; 32],
        close_time: Utc
            .timestamp_opt(1_700_000_000 + i64::from(ledger), 0)
            .unwrap(),
    }
}

fn event(ledger: u32, idx: u32, c: &ContractAddress) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: 0,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: cursor(ledger).close_time,
        event_type: "contract",
        name: Some("transfer".into()),
        topics: json!(["transfer"]),
        data: json!({ "amount": "340282366920938463463374607431768211455" }),
        event_xdr: vec![1, 2, 3],
        wasm_hash: None,
        decode_mode: "generic",
        fields: None,
        spec_event: None,
    }
}

#[tokio::test]
async fn contracts_crud() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    let c = contract(1);
    assert!(s.add_contract(Network::Testnet, &c).await.unwrap());
    assert!(!s.add_contract(Network::Testnet, &c).await.unwrap());
    assert!(s.add_contract(Network::Mainnet, &c).await.unwrap());
    let w = s.watched_contracts(Network::Testnet).await.unwrap();
    assert_eq!(w.len(), 1);
    assert_eq!(w[0].contract, c);
    assert_eq!(w[0].executable, None);
    assert!(s.add_contract(Network::Local, &c).await.unwrap());
    assert_eq!(s.list_contracts().await.unwrap().len(), 3);
    assert!(
        s.remove_contract(tide_store::DEFAULT_TENANT, Network::Testnet, &c)
            .await
            .unwrap()
    );
    assert!(
        !s.remove_contract(tide_store::DEFAULT_TENANT, Network::Testnet, &c)
            .await
            .unwrap()
    );
    assert!(
        s.watched_contracts(Network::Testnet)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn commit_page_is_atomic_idempotent_and_guarded() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    let n = Network::Testnet;
    let c = contract(2);
    assert_eq!(s.cursor(n).await.unwrap(), None);

    // First page creates the cursor; events span two partitions.
    let l1 = PARTITION_SIZE - 1;
    let first = cursor(l1);
    s.commit_page(n, None, &first, (1, &[]), &[event(l1, 0, &c)], &[])
        .await
        .unwrap();
    assert_eq!(s.cursor(n).await.unwrap(), Some(first.clone()));

    let l2 = PARTITION_SIZE;
    let second = cursor(l2);
    let page = [event(l2, 0, &c), event(l2, 1, &c)];
    s.commit_page(n, Some(&first), &second, (1, &[]), &page, &[])
        .await
        .unwrap();

    // Replaying with a stale prev cursor is rejected and changes nothing.
    let err = s
        .commit_page(
            n,
            Some(&first),
            &cursor(l2 + 1),
            (1, &[]),
            &[event(l2 + 1, 0, &c)],
            &[],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CursorConflict { .. }));
    // A second "first" page is rejected too.
    let err = s
        .commit_page(n, None, &first, (1, &[]), &[], &[])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CursorConflict { .. }));
    assert_eq!(s.cursor(n).await.unwrap(), Some(second.clone()));

    // Duplicate events are ignored.
    s.commit_page(n, Some(&second), &cursor(l2 + 1), (1, &[]), &page, &[])
        .await
        .unwrap();

    let events = s.recent_events(n, Some(&c), 10).await.unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!((events[0].ledger, events[0].event_index), (l2, 1));
    assert_eq!(
        events[0].data,
        json!({ "amount": "340282366920938463463374607431768211455" })
    );
    assert_eq!(events[0].tx_hash, "09".repeat(32));
    assert!(
        s.recent_events(Network::Mainnet, None, 10)
            .await
            .unwrap()
            .is_empty()
    );

    let parts: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
         WHERE i.inhparent = 'events'::regclass ORDER BY 1",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    assert_eq!(parts, vec!["events_p0000000000", "events_p0001000000"]);
}
