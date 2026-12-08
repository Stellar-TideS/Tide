#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::HashMap;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::json;
use tide_core::{ContractAddress, EventStage, Network, TopicFilter};
use tide_store::testing::TestDb;
use tide_store::{
    Cursor, DEFAULT_TENANT, EncryptedSecret, NewBackfill, NewEvent, NewSubscription, Plan, Store,
    TenantStatus, TenantUpdate, period_of,
};

const NET: Network = Network::Testnet;

fn contract(b: u8) -> ContractAddress {
    ContractAddress::from_bytes([b; 32])
}

fn filter(name: &str) -> TopicFilter {
    TopicFilter(vec![json!(name), json!("**")])
}

fn cursor(ledger: u32, close: i64) -> Cursor {
    Cursor {
        ledger,
        hash: [ledger as u8; 32],
        close_time: Utc.timestamp_opt(close, 0).unwrap(),
    }
}

fn event(ledger: u32, idx: u32, c: &ContractAddress, name: &str, close: i64) -> NewEvent {
    NewEvent {
        ledger,
        tx_index: 0,
        event_index: idx,
        op_index: Some(0),
        stage: EventStage::Operation,
        contract_id: c.clone(),
        tx_hash: [9; 32],
        tx_successful: true,
        close_time: Utc.timestamp_opt(close, 0).unwrap(),
        event_type: "contract",
        name: Some(name.into()),
        topics: json!([name, "GA"]),
        data: json!("1"),
        event_xdr: vec![1],
        wasm_hash: None,
        decode_mode: "generic",
        fields: None,
        spec_event: None,
    }
}

async fn usage(s: &Store, tenant: i64) -> HashMap<String, u64> {
    let m = period_of(Utc::now());
    s.usage(tenant, m, m)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, k, n)| (k, n))
        .collect()
}

async fn subscribe(s: &Store, tenant: i64, c: &ContractAddress) -> i64 {
    s.create_subscription(&NewSubscription {
        tenant_id: tenant,
        network: NET,
        contract: c.clone(),
        url: "http://example.com/hook".into(),
        topic_filters: vec![],
        field_filters: vec![],
        secret: EncryptedSecret {
            ciphertext: vec![1],
            nonce: vec![0; 12],
        },
    })
    .await
    .unwrap()
    .id
}

async fn outbox(s: &Store, sub: i64) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM webhook_outbox WHERE subscription_id = $1")
        .bind(sub)
        .fetch_one(s.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn registrations_union_filters_across_tenants() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    let a = s.create_tenant("a", "unlimited", None).await.unwrap();
    let b = s.create_tenant("b", "unlimited", None).await.unwrap();
    assert_eq!(
        s.tenant_by_name("default").await.unwrap().unwrap().id,
        DEFAULT_TENANT
    );
    let c = contract(1);

    assert!(
        s.register_contract(a.id, NET, &c, &[filter("transfer")])
            .await
            .unwrap()
    );
    assert!(
        s.register_contract(b.id, NET, &c, &[filter("mint")])
            .await
            .unwrap()
    );
    let w = s.contract(NET, &c).await.unwrap().unwrap();
    assert_eq!(w.topic_filters, vec![filter("transfer"), filter("mint")]);

    // Each tenant sees its own filters.
    let mine = s.tenant_contract(b.id, NET, &c).await.unwrap().unwrap();
    assert_eq!(mine.topic_filters, vec![filter("mint")]);
    assert!(
        s.tenant_contract(DEFAULT_TENANT, NET, &c)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(s.tenant_contracts(a.id, None).await.unwrap().len(), 1);

    // An unfiltered registration indexes everything; replacing filters is not a new one.
    assert!(!s.register_contract(b.id, NET, &c, &[]).await.unwrap());
    assert!(
        s.contract(NET, &c)
            .await
            .unwrap()
            .unwrap()
            .topic_filters
            .is_empty()
    );

    assert!(s.remove_contract(b.id, NET, &c).await.unwrap());
    assert!(!s.remove_contract(b.id, NET, &c).await.unwrap());
    let w = s.contract(NET, &c).await.unwrap().unwrap();
    assert_eq!(w.topic_filters, vec![filter("transfer")]);

    // The last registration going stops indexing.
    assert!(s.remove_contract(a.id, NET, &c).await.unwrap());
    assert!(s.contract(NET, &c).await.unwrap().is_none());
    assert_eq!(s.tenant_counts(a.id).await.unwrap(), (0, 0));
}

#[tokio::test]
async fn metering_and_event_quota() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    s.upsert_plan(&Plan {
        id: "small".into(),
        max_events_per_month: Some(3),
        ..Plan::default()
    })
    .await
    .unwrap();
    let a = s.create_tenant("a", "small", None).await.unwrap();
    let b = s.create_tenant("b", "unlimited", None).await.unwrap();
    let c = contract(1);
    s.register_contract(a.id, NET, &c, &[filter("transfer")])
        .await
        .unwrap();
    s.register_contract(b.id, NET, &c, &[]).await.unwrap();
    let sub_a = subscribe(s, a.id, &c).await;
    let sub_b = subscribe(s, b.id, &c).await;

    let now = Utc::now().timestamp();
    let page = vec![
        event(10, 0, &c, "transfer", now),
        event(10, 1, &c, "mint", now),
        event(10, 2, &c, "transfer", now),
        event(10, 3, &contract(2), "transfer", now),
    ];
    s.commit_page(
        NET,
        None,
        &cursor(10, now),
        (10, std::slice::from_ref(&c)),
        &page,
        &[],
    )
    .await
    .unwrap();
    // A pays for the transfers it registered; B for every event of the contract; nobody
    // for the unregistered contract.
    assert_eq!(usage(s, a.id).await["events_indexed"], 2);
    assert_eq!(usage(s, b.id).await["events_indexed"], 3);
    assert_eq!(s.events_this_month(a.id).await.unwrap(), 2);
    assert_eq!(outbox(s, sub_a).await, 3);
    assert_eq!(outbox(s, sub_b).await, 3);

    // Two more transfers take A past its quota of 3: the page that crosses it is still
    // delivered, later pages are not.
    let page = vec![
        event(11, 0, &c, "transfer", now),
        event(11, 1, &c, "transfer", now),
    ];
    s.commit_page(
        NET,
        Some(&cursor(10, now)),
        &cursor(11, now),
        (10, &[]),
        &page,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(s.events_this_month(a.id).await.unwrap(), 4);
    assert_eq!(outbox(s, sub_a).await, 5);
    let page = vec![event(12, 0, &c, "transfer", now)];
    s.commit_page(
        NET,
        Some(&cursor(11, now)),
        &cursor(12, now),
        (10, &[]),
        &page,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(outbox(s, sub_a).await, 5, "over quota: not enqueued");
    assert_eq!(outbox(s, sub_b).await, 6);

    // Backfill jobs of an over-quota tenant wait.
    for t in [a.id, b.id] {
        s.create_backfill(&NewBackfill {
            tenant_id: t,
            network: NET,
            contract: c.clone(),
            from_ledger: 1,
            to_ledger: Some(5),
            deliver_webhooks: false,
        })
        .await
        .unwrap();
    }
    let lease = Duration::from_secs(60);
    let job = s.claim_backfill("w", lease, &[NET]).await.unwrap().unwrap();
    assert_eq!(job.tenant_id, b.id);
    assert!(
        s.claim_backfill("w", lease, &[NET])
            .await
            .unwrap()
            .is_none()
    );

    // A suspended tenant's webhooks are neither queued nor claimed.
    s.update_tenant(
        b.id,
        &TenantUpdate {
            status: Some(TenantStatus::Suspended),
            ..TenantUpdate::default()
        },
    )
    .await
    .unwrap();
    assert!(
        s.claim_subscriptions("w", lease, 10)
            .await
            .unwrap()
            .iter()
            .all(|c| c.subscription.tenant_id != b.id)
    );

    s.record_usage(&[(a.id, tide_store::Metric::ApiRequests, 7)])
        .await
        .unwrap();
    s.record_usage(&[(a.id, tide_store::Metric::ApiRequests, 3)])
        .await
        .unwrap();
    assert_eq!(usage(s, a.id).await["api_requests"], 10);
    // Usage is metered past the quota too (billable as overage); only delivery stops.
    assert_eq!(s.events_this_month(a.id).await.unwrap(), 5);
}

#[tokio::test]
async fn api_keys() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    let a = s.create_tenant("a", "unlimited", None).await.unwrap();
    let (k, key) = s.create_api_key(a.id, "ci").await.unwrap();
    assert!(key.starts_with(&format!("tide_{}_", k.prefix)));
    let (id, t) = s.authenticate(&key).await.unwrap().unwrap();
    assert_eq!((id, t.id), (k.id, a.id));

    let forged = format!("tide_{}_{}", k.prefix, "x".repeat(40));
    assert!(s.authenticate(&forged).await.unwrap().is_none());
    assert!(s.authenticate("nonsense").await.unwrap().is_none());

    s.touch_api_keys(&[k.id]).await.unwrap();
    assert!(s.api_keys(a.id).await.unwrap()[0].last_used_at.is_some());

    // Only the owner (or an operator, with no tenant) can revoke.
    assert!(!s.revoke_api_key(k.id, Some(DEFAULT_TENANT)).await.unwrap());
    assert!(s.revoke_api_key(k.id, Some(a.id)).await.unwrap());
    assert!(s.authenticate(&key).await.unwrap().is_none());
    assert!(!s.revoke_api_key(k.id, None).await.unwrap());
}

#[tokio::test]
async fn retention_deletes_only_what_no_tenant_keeps() {
    let db = TestDb::start().await.unwrap();
    let s = &db.store;
    s.upsert_plan(&Plan {
        id: "short".into(),
        retention_days: Some(30),
        ..Plan::default()
    })
    .await
    .unwrap();
    let a = s.create_tenant("a", "short", None).await.unwrap();
    let b = s.create_tenant("b", "short", Some(90)).await.unwrap();
    let forever = s.create_tenant("f", "unlimited", None).await.unwrap();
    assert_eq!(b.retention_days(), Some(90));

    let day = 86_400;
    let now = Utc::now().timestamp();
    let (shared, kept, unwatched) = (contract(1), contract(2), contract(3));
    s.register_contract(a.id, NET, &shared, &[]).await.unwrap();
    s.register_contract(b.id, NET, &shared, &[]).await.unwrap();
    s.register_contract(a.id, NET, &kept, &[]).await.unwrap();
    s.register_contract(forever.id, NET, &kept, &[])
        .await
        .unwrap();

    let mut page = Vec::new();
    for (i, age) in [100, 60, 10].into_iter().enumerate() {
        for (j, c) in [&shared, &kept, &unwatched].into_iter().enumerate() {
            page.push(event(10, (i * 3 + j) as u32, c, "t", now - age * day));
        }
    }
    s.commit_page(NET, None, &cursor(10, now), (10, &[]), &page, &[])
        .await
        .unwrap();

    // `shared` keeps the longest retention of its tenants (90 days): one event goes.
    assert_eq!(s.apply_retention(1000).await.unwrap(), 1);
    assert_eq!(s.apply_retention(1000).await.unwrap(), 0);
    let left: Vec<(String, i64)> = sqlx::query_as(
        "SELECT contract_id, count(*) FROM events GROUP BY contract_id ORDER BY contract_id",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let left: HashMap<String, i64> = left.into_iter().collect();
    assert_eq!(left[shared.as_str()], 2);
    assert_eq!(left[kept.as_str()], 3);
    assert_eq!(left[unwatched.as_str()], 3);

    // Without the 90-day override both tenants allow 30 days.
    s.update_tenant(
        b.id,
        &TenantUpdate {
            retention_days: Some(None),
            ..TenantUpdate::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(s.apply_retention(1).await.unwrap(), 1, "batched");
    assert_eq!(s.apply_retention(1000).await.unwrap(), 0);
}
