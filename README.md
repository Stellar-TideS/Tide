# Tide

Soroban event indexer and webhook service for Stellar. You register a contract ID, and Tide decodes, stores and serves its events.

Status: **phase (a)**: live ingestion and generic decoding. The query API, spec-based decoding, webhooks, data lake backfill and multi-tenancy come in later phases.

## How it works

For each network, Tide pulls full `LedgerCloseMeta` records from Stellar RPC `getLedgers`. It treats RPC as untrusted and checks every ledger before using it:

- **Header hash:** it recomputes the header hash (SHA-256 of the header XDR) and compares it with the hash RPC reports.
- **Chaining:** each ledger's `previousLedgerHash` must equal the stored hash of the ledger before it.
- **Sequence:** sequence numbers must be contiguous.

Events from registered contracts are decoded to JSON. Each page of events and the new cursor are committed in one Postgres transaction. When anything fails, the cursor stays where it is and the page is retried. So a restart, an RPC outage or a bad response never skips or duplicates a ledger.

| Crate | Purpose |
|---|---|
| `tide-core` | Shared types: `Network`, `ContractAddress`, `EventStage` |
| `tide-decode` | `ScVal` → JSON decoding (spec-based decoding comes in phase b) |
| `tide-store` | Postgres schema, migrations, the atomic page commit, partitions |
| `tide-ingest` | RPC client, ledger checks, the per-network ingest loop |
| `tide-cli` | The `tide` binary |

`api` and `webhooks` will be added in phases (c) and (d).

## Running phase (a)

Requirements: Rust (stable) and Docker.

```sh
docker compose up -d postgres
export TIDE_DATABASE_URL=postgres://tide:tide@localhost:5432/tide
export TIDE_TESTNET_RPC_URL=https://soroban-testnet.stellar.org

cargo run -p tide-cli -- migrate
# Native XLM contract on testnet: busy, so you see events within seconds.
cargo run -p tide-cli -- contracts add testnet CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC
cargo run -p tide-cli -- ingest            # Ctrl-C or SIGTERM stops it cleanly
cargo run -p tide-cli -- events testnet --limit 5
```

The first run starts at the RPC's latest ledger. Use `--testnet-start-ledger N` to start at ledger N instead; it must be within the RPC retention window, about 7 days. After the first run, Tide always resumes from the stored cursor.

To run Tide in Docker against public testnet, use `docker compose --profile app up -d`.

`docker compose --profile local up -d quickstart` starts a local Stellar network with RPC at `http://localhost:8000/rpc`. Its passphrase is neither mainnet's nor testnet's, so Tide refuses it for now. A `local` network type is planned for the end-to-end tests that deploy contracts.

### Configuration

| Env var | Default | Meaning |
|---|---|---|
| `TIDE_DATABASE_URL` | (none) | Postgres URL (required) |
| `TIDE_TESTNET_RPC_URL` / `TIDE_MAINNET_RPC_URL` | (none) | Each network with a URL is ingested; both can run at once |
| `TIDE_TESTNET_START_LEDGER` / `TIDE_MAINNET_START_LEDGER` | latest | First ledger, used only when there is no cursor yet |
| `TIDE_BATCH_SIZE` | 10 | Ledgers per `getLedgers` call (a mainnet ledger is about 1 MB of XDR) |
| `TIDE_POLL_INTERVAL_MS` | 2000 | Wait between polls once caught up |
| `TIDE_METRICS_ADDR` | `0.0.0.0:9100` | Prometheus endpoint, `/metrics` |
| `TIDE_LOG_FORMAT` | `text` | `text` or `json` |
| `RUST_LOG` | `info` | Log filter |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (unset) | If set, traces are exported over OTLP/HTTP (try `docker compose --profile observability up -d`) |

### Metrics

All metrics are labelled by `network`.

| Metric | Meaning |
|---|---|
| `tide_ingest_ledger` | Last committed ledger |
| `tide_rpc_latest_ledger` | Latest ledger RPC reports |
| `tide_ingest_lag_ledgers` | Ledgers behind RPC |
| `tide_ingest_lag_seconds` | Seconds since the last committed ledger closed |
| `tide_ingest_stalled` | 1 when the cursor has fallen behind RPC retention |
| `tide_ingest_ledgers_total`, `tide_ingest_events_total` | Ledgers and events committed |
| `tide_ingest_errors_total{kind}` | Failed steps. `kind` is one of `rpc`, `store`, `continuity`, `behind_retention`, `rpc_behind_cursor` |

### Failure behaviour

| Situation | What Tide does |
|---|---|
| RPC down or timing out | Retries with exponential backoff and jitter (capped at 60 s). The cursor does not move. |
| Ledger fails a hash, chaining or sequence check | Rejects the page, logs it, counts it as `continuity` and retries. |
| Cursor older than RPC retention | Raises the `behind_retention` error and sets `tide_ingest_stalled=1`. It never skips ahead. The data lake backfill in phase (e) fills these gaps automatically. |
| RPC's latest ledger is behind the cursor (lagging RPC or a testnet reset) | Raises the `rpc_behind_cursor` error and retries. |
| RPC serves a different network | Fatal at startup. |
| Two ingesters on one network | The cursor update only succeeds if the cursor still has the value this ingester last read, so only one ingester can advance it. |

## Event JSON (generic decoding)

| `ScVal` | JSON |
|---|---|
| bool, void, u32, i32 | bool, `null`, number |
| u64, i64, timepoint, duration, u128, i128, u256, i256 | **decimal string**, exact |
| bytes, bytesN | lowercase hex string |
| string, symbol | string |
| address | strkey (`G…`, `C…`, `M…`, `B…`, `L…`) |
| vec | array |
| map with only symbol or string keys | object |
| any other map | `[{"key": …, "value": …}]` |
| error | `{"error": {"type": "Contract", "code": 42}}` |

The full event XDR is stored as well, so nothing is lost.

An event's position is `(ledger, tx_index, event_index)`. Event indexes are counted over every event in the transaction before filtering, so an event's position never depends on which contracts are registered. Within a transaction, the order is:

1. `before_all_txs` (fees)
2. operation events
3. `after_tx`
4. `after_all_txs` (fee refunds)

`stage` and `op_index` are stored with each event.

## Storage

`events` is range-partitioned on `ledger`, with 1,000,000 ledgers per partition (about two months). Partitions are created on demand, in the same transaction as the first insert into them.

## Development

```sh
cargo test --workspace                                  # needs Docker (testcontainers Postgres)
cargo clippy --workspace --all-targets -- -D warnings   # unwrap/expect/panic are denied outside tests
```

Tests include:
- two real testnet ledgers (`crates/ingest/tests/data`), cross-checked event for event against RPC `getEvents`;
- fake-RPC tests for restart and resume, a forked chain, a gap behind retention, wrong-network detection, and cancellation.
