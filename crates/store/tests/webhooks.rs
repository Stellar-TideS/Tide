#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::json;
use tide_core::{ContractAddress, EventPosition, EventStage, Network};
use tide_store::testing::TestDb;
use tide_store::{
    AttemptRecord, Cursor, EncryptedSecret, NewEvent, NewSubscription, Outcome, Store,
    SubscriptionStatus, SubscriptionUpdate,
};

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

fn event(ledger: u32, idx: u32, c: &ContractAddress, name: &str, amount: &str) -> NewEvent {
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
        name: Some(name.into()),
        topics: json!([name, "GA"]),
        data: json!(amount),
        event_xdr: vec![1],
        wasm_hash: None,
        decode_mode: "token",
        fields: Some(json!({ "amount": amount })),
        spec_event: None,
    }
}

fn pos(ledger: u32, idx: u32) -> EventPosition {
    EventPosition {
        ledger,
        tx_index: 0,
        event_index: idx,
    }
}

async fn subscribe(
    s: &Store,
    c: &ContractAddress,
    topics: serde_json::Value,
    fields: serde_json::Value,
) -> i64 {
    s.create_subscription(&NewSubscription {
        tenant_id: tide_store::DEFAULT_TENANT,
        network: Network::Testnet,
        contract: c.clone(),
        url: "http://example.com/hook".into(),
        topic_filters: serde_json::from_value(topics).unwrap(),
        field_filters: serde_json::from_value(fields).unwrap(),
        secret: EncryptedSecret {
            ciphertext: vec![1, 2],
            nonce: vec![0; 12],
        },
    })
    .await
    .unwrap()
    .id
}

fn positions(items: &[tide_store::OutboxItem]) -> Vec<EventPosition> {
    items.iter().map(|i| i.position).collect()
}

#[tokio::test]
async fn enqueue_filters_lease_and_replay() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    let (a, b) = (contract(1), contract(2));
    let all = subscribe(s, &a, json!([]), json!([])).await;
    let big = subscribe(
        s,
        &a,
        json!([["transfer", "**"]]),
        json!([{ "path": "fields.amount", "op": "gte", "value": "100000000000000000000" }]),
    )
    .await;
    let other = subscribe(s, &b, json!([]), json!([])).await;
    let off = subscribe(s, &a, json!([]), json!([])).await;
    s.update_subscription(
        off,
        &SubscriptionUpdate {
            disable: Some("test".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let page = [
        event(10, 0, &a, "transfer", "5"),
        event(
            10,
            1,
            &a,
            "transfer",
            "340282366920938463463374607431768211455",
        ),
        event(10, 2, &a, "mint", "340282366920938463463374607431768211455"),
        event(10, 3, &b, "transfer", "1"),
    ];
    let queued = s
        .commit_page(Network::Testnet, None, &cursor(10), (1, &[]), &page, &[])
        .await
        .unwrap();
    assert_eq!(queued, 3 + 1 + 1);
    assert_eq!(
        positions(&s.pending_deliveries(all, 10).await.unwrap()),
        [pos(10, 0), pos(10, 1), pos(10, 2)]
    );
    let bigq = s.pending_deliveries(big, 10).await.unwrap();
    assert_eq!(positions(&bigq), [pos(10, 1)]);
    // The joined event is the stored one.
    assert_eq!(
        bigq[0].event.as_ref().unwrap().fields,
        Some(json!({"amount": "340282366920938463463374607431768211455"}))
    );
    assert_eq!(s.pending_deliveries(other, 10).await.unwrap().len(), 1);
    assert!(s.pending_deliveries(off, 10).await.unwrap().is_empty());

    // Leases are exclusive until released or expired.
    let lease = Duration::from_secs(30);
    let got = s.claim_subscriptions("w1", lease, 10).await.unwrap();
    let mut ids: Vec<i64> = got.iter().map(|l| l.subscription.id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [all, big, other]);
    assert_eq!(got[0].secret.ciphertext, vec![1, 2]);
    assert!(
        s.claim_subscriptions("w2", lease, 10)
            .await
            .unwrap()
            .is_empty()
    );

    // Only the lease holder can record attempts.
    let rec = |outcome, attempt| AttemptRecord {
        position: pos(10, 0),
        attempt,
        outcome,
        status_code: Some(500),
        error: Some("HTTP 500"),
        duration: Duration::from_millis(12),
        disable: None,
    };
    assert!(
        s.record_attempt(all, "w2", &rec(Outcome::Dead, 1))
            .await
            .unwrap()
            .is_err()
    );
    let later = Utc::now() + chrono::Duration::hours(1);
    s.record_attempt(all, "w1", &rec(Outcome::Retry { retry_at: later }, 1))
        .await
        .unwrap()
        .unwrap();
    let sub = s.subscription(all).await.unwrap().unwrap();
    assert_eq!(sub.consecutive_failures, 1);
    // Backing off: not claimable after release.
    s.release_lease(all, "w1").await.unwrap();
    assert!(
        s.claim_subscriptions("w2", lease, 10)
            .await
            .unwrap()
            .is_empty()
    );

    // Replaying dead letters clears the backoff.
    let l = s
        .claim_subscriptions("w1", Duration::ZERO, 10)
        .await
        .unwrap();
    assert!(l.is_empty());
    sqlx::query("UPDATE webhook_subscriptions SET lease_owner = 'w1', lease_until = now() + interval '1 minute' WHERE id = $1")
        .bind(all)
        .execute(s.pool())
        .await
        .unwrap();
    s.record_attempt(all, "w1", &rec(Outcome::Dead, 2))
        .await
        .unwrap()
        .unwrap();
    let mut ok = rec(Outcome::Delivered, 1);
    ok.position = pos(10, 1);
    ok.status_code = Some(200);
    ok.error = None;
    s.record_attempt(all, "w1", &ok).await.unwrap().unwrap();
    assert_eq!(
        s.subscription(all)
            .await
            .unwrap()
            .unwrap()
            .consecutive_failures,
        0
    );
    assert_eq!(
        positions(&s.dead_letters(all, None, 10).await.unwrap()),
        [pos(10, 0)]
    );
    assert_eq!(
        positions(&s.pending_deliveries(all, 10).await.unwrap()),
        [pos(10, 2)]
    );
    let log = s.delivery_log(all, None, 10).await.unwrap();
    let outcomes: Vec<&str> = log.iter().map(|l| l.outcome.as_str()).collect();
    assert_eq!(outcomes, ["delivered", "dead", "retry"]);
    assert_eq!(log[1].attempt, 2);
    assert_eq!(
        s.delivery_log(all, Some(log[1].id), 10)
            .await
            .unwrap()
            .len(),
        1
    );

    let depth = s.queue_depth().await.unwrap();
    assert_eq!((depth.pending, depth.dead), (1 + 1 + 1, 1));
    assert_eq!(s.replay_dead_letters(all).await.unwrap(), 1);
    assert_eq!(
        positions(&s.pending_deliveries(all, 10).await.unwrap()),
        [pos(10, 0), pos(10, 2)]
    );

    // Range replay re-queues delivered events too, with current filters.
    assert_eq!(s.replay_range(all, 10, 10).await.unwrap(), 3);
    assert_eq!(s.pending_deliveries(all, 10).await.unwrap().len(), 3);
    assert_eq!(s.replay_range(big, 0, 9).await.unwrap(), 0);

    // Disabling via the worker path clears the lease and records the reason.
    sqlx::query("UPDATE webhook_subscriptions SET lease_owner = 'w1' WHERE id = $1")
        .bind(other)
        .execute(s.pool())
        .await
        .unwrap();
    let mut dis = rec(Outcome::Retry { retry_at: later }, 1);
    dis.position = pos(10, 3);
    dis.disable = Some("endpoint returned 410 Gone");
    s.record_attempt(other, "w1", &dis).await.unwrap().unwrap();
    let o = s.subscription(other).await.unwrap().unwrap();
    assert_eq!(o.status, SubscriptionStatus::Disabled);
    assert_eq!(
        o.disabled_reason.as_deref(),
        Some("endpoint returned 410 Gone")
    );
    assert!(o.disabled_at.is_some());
    let o = s
        .update_subscription(
            other,
            &SubscriptionUpdate {
                enable: true,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (o.status, o.consecutive_failures, o.disabled_reason),
        (SubscriptionStatus::Active, 0, None)
    );

    // Pruning only removes delivered rows and old log entries.
    sqlx::query("UPDATE webhook_outbox SET status = 'delivered', updated_at = now() - interval '8 days' WHERE subscription_id = $1")
        .bind(big)
        .execute(s.pool())
        .await
        .unwrap();
    let (outbox, _) = s
        .prune_deliveries(Duration::from_secs(7 * 86400))
        .await
        .unwrap();
    assert_eq!(outbox, 1);
    assert!(s.delete_subscription(all).await.unwrap());
    assert!(s.delivery_log(all, None, 10).await.unwrap().is_empty());
}
