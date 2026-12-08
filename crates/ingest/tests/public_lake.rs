//! Reads the public testnet data lake and checks it against RPC. Needs network access:
//! `cargo test -p tide-ingest --test public_lake -- --ignored`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::time::Duration;

use tide_core::Network;
use tide_ingest::datalake::{DataLake, public_url};
use tide_ingest::ledger::{WatchSet, process_metas};
use tide_ingest::rpc::RpcClient;

#[tokio::test]
#[ignore = "network"]
async fn public_testnet_lake_matches_rpc() {
    let net = Network::Testnet;
    let lake = DataLake::open(public_url(net).unwrap(), net).await.unwrap();
    let rpc = RpcClient::new(
        "https://soroban-testnet.stellar.org",
        Duration::from_secs(30),
    )
    .unwrap();
    let health = rpc.get_health().await.unwrap();
    // Well inside retention, and old enough to be in the lake.
    let start = health.oldest_ledger + 1000;
    let metas = lake.get_ledgers(start, 5).await.unwrap();
    assert_eq!(metas.len(), 5);
    let parsed = process_metas(None, start, &metas, &WatchSet::default()).unwrap();
    let page = rpc.get_ledgers(start, 5).await.unwrap();
    for (p, r) in parsed.iter().zip(&page.ledgers) {
        assert_eq!(p.cursor.ledger, r.sequence);
        assert_eq!(hex::encode(p.cursor.hash), r.hash.to_lowercase());
    }
    println!(
        "lake {} matches RPC for ledgers {start}..{}",
        lake.url(),
        start + 4
    );
}
