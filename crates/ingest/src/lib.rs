//! Ledger ingestion: RPC client, ledger validation and the live ingest loop.

pub mod ingester;
pub mod ledger;
pub mod pipeline;
pub mod resolver;
pub mod rpc;

#[cfg(any(test, feature = "fixtures"))]
pub mod fixtures;

pub use ingester::{IngestError, Ingester, IngesterConfig, Step};

/// Registers metric descriptions so the Prometheus endpoint documents them.
pub fn describe_metrics() {
    use metrics::{describe_counter, describe_gauge};
    describe_gauge!("tide_ingest_ledger", "Last committed ledger per network.");
    describe_gauge!("tide_rpc_latest_ledger", "Latest ledger reported by RPC.");
    describe_gauge!(
        "tide_ingest_lag_ledgers",
        "RPC latest ledger minus last committed ledger."
    );
    describe_gauge!(
        "tide_ingest_lag_seconds",
        "Seconds since the last committed ledger closed."
    );
    describe_gauge!(
        "tide_ingest_stalled",
        "1 when ingestion cannot proceed without backfill."
    );
    describe_counter!("tide_ingest_ledgers_total", "Ledgers committed.");
    describe_counter!("tide_ingest_events_total", "Events committed.");
    describe_counter!(
        "tide_webhook_enqueued_total",
        "Webhook deliveries queued by ingestion."
    );
    describe_counter!("tide_ingest_errors_total", "Failed ingest steps by kind.");
}
