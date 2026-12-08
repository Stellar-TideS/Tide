//! Ledger ingestion: RPC and data lake sources, ledger validation, the live ingest loop
//! and backfill jobs.

pub mod backfill;
pub mod datalake;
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
    describe_counter!(
        "tide_ingest_lake_ledgers_total",
        "Ledgers live ingestion read from the data lake."
    );
    describe_counter!(
        "tide_backfill_ledgers_total",
        "Ledgers read by backfill jobs."
    );
    describe_counter!(
        "tide_backfill_events_total",
        "Events found by backfill jobs (stored or already present)."
    );
    describe_counter!("tide_backfill_errors_total", "Failed backfill steps.");
    describe_gauge!("tide_backfill_jobs", "Backfill jobs by status.");
}
