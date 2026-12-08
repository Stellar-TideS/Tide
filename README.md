# Tide

Soroban event indexer and webhook service for Stellar. You register a contract ID, and Tide decodes, stores and serves its events.

Status: **phase (c)**:
- **(a)** live ingestion and generic decoding;
- **(b)** spec-based decoding, upgrade tracking and standard token events;
- **(c)** HTTP query API, live Server-Sent Events stream and OpenAPI.

Webhooks, data lake backfill and multi-tenancy come in later phases.

## How it works

For each network, Tide pulls full `LedgerCloseMeta` records from Stellar RPC `getLedgers`. It treats RPC as untrusted and checks every ledger before using it:

- **Header hash:** it recomputes the header hash (SHA-256 of the header XDR) and compares it with the hash RPC reports.
- **Chaining:** each ledger's `previousLedgerHash` must equal the stored hash of the ledger before it.
- **Sequence:** sequence numbers must be contiguous.

Events from registered contracts are decoded to JSON (see [Decoding](#decoding)). Each page of events and the new cursor are committed in one Postgres transaction. When anything fails, the cursor stays where it is and the page is retried. So a restart, an RPC outage or a bad response never skips or duplicates a ledger.

| Crate | Purpose |
|---|---|
| `tide-core` | Shared types: `Network`, `ContractAddress`, `Executable`, `EventStage` |
| `tide-decode` | Contract specs, spec-based and token decoding, `ScVal` → JSON |
| `tide-store` | Postgres schema, migrations, the atomic page commit, partitions, specs and executables |
| `tide-ingest` | RPC client, ledger checks, executable resolution, the per-network ingest loop |
| `tide-api` | HTTP API (axum), SSE stream, OpenAPI (utoipa) |
| `tide-cli` | The `tide` binary |

`webhooks` will be added in phase (d).

## Running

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
cargo run -p tide-cli -- contracts list            # executable kind and wasm hash per contract
cargo run -p tide-cli -- contracts spec testnet <C…> # decoded spec and executable history
```

The first run starts at the RPC's latest ledger. Use `--testnet-start-ledger N` to start at ledger N instead; it must be within the RPC retention window, about 7 days. After the first run, Tide always resumes from the stored cursor.

To serve the API: `cargo run -p tide-cli -- serve` (see [API](#api)). Ingest and API are separate processes and can be scaled independently; they share only Postgres.

To run Tide in Docker against public testnet, use `docker compose --profile app up -d`. This starts the ingester and the API on `:8080`.

`docker compose --profile local up -d quickstart` starts a standalone network with RPC at `http://localhost:8000/rpc`. To index it, use network `local` and set `TIDE_LOCAL_RPC_URL=http://localhost:8000/rpc`. Tide checks that the RPC reports the standalone passphrase, `Standalone Network ; February 2017`.

### Configuration

| Env var | Default | Meaning |
|---|---|---|
| `TIDE_DATABASE_URL` | (none) | Postgres URL (required) |
| `TIDE_TESTNET_RPC_URL` / `TIDE_MAINNET_RPC_URL` / `TIDE_LOCAL_RPC_URL` | (none) | Each network with a URL is ingested; they can all run at once |
| `TIDE_{TESTNET,MAINNET,LOCAL}_START_LEDGER` | latest | First ledger, used only when there is no cursor yet |
| `TIDE_BATCH_SIZE` | 10 | Ledgers per `getLedgers` call (a mainnet ledger is about 1 MB of XDR) |
| `TIDE_POLL_INTERVAL_MS` | 2000 | Wait between polls once caught up |
| `TIDE_METRICS_ADDR` | `0.0.0.0:9100` | Ingester Prometheus endpoint, `/metrics` |
| `TIDE_API_ADDR` | `0.0.0.0:8080` | API listen address |
| `TIDE_API_TOKENS` | (unset) | Comma-separated bearer tokens for `/v1`. Unset means no authentication (logged as a warning) |
| `TIDE_STREAM_POLL_MS` | 5000 | How often an idle stream re-checks the database if no notification arrives |
| `TIDE_API_METRICS_ADDR` | `0.0.0.0:9101` | API Prometheus endpoint |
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
| `tide_http_requests_total{method,route,status}` | API requests (not labelled by network) |
| `tide_http_request_seconds{method,route}` | API time to response headers |

### Failure behaviour

| Situation | What Tide does |
|---|---|
| RPC down or timing out | Retries with exponential backoff and jitter (capped at 60 s). The cursor does not move. |
| Ledger fails a hash, chaining or sequence check | Rejects the page, logs it, counts it as `continuity` and retries. |
| Cursor older than RPC retention | Raises the `behind_retention` error and sets `tide_ingest_stalled=1`. It never skips ahead. The data lake backfill in phase (e) fills these gaps automatically. |
| RPC's latest ledger is behind the cursor (lagging RPC or a testnet reset) | Raises the `rpc_behind_cursor` error and retries. |
| RPC serves a different network | Fatal at startup. |
| Two ingesters on one network | The cursor update only succeeds if the cursor still has the value this ingester last read, so only one ingester can advance it. |

## Decoding

Every event gets `topics` and `data` in the generic JSON form below. Most events also get `fields`: named, typed parameters from the first decoder that matches.

| `decode_mode` | When | `fields` |
|---|---|---|
| `spec` | The contract's spec declares a matching event (`#[contractevent]`, soroban-sdk 23+). `spec_event` holds the event type name. | Every declared parameter, typed by the spec |
| `token` | No spec match, but the event has a standard token shape (SEP-41 or Stellar Asset Contract): `transfer`, `mint`, `burn`, `clawback`, `approve`, `fee`, `set_admin`, `set_authorized` | `from`, `to`, `amount`, `to_muxed_id`, `asset`, `admin`, `spender`, … |
| `generic` | Nothing else matched | none |

**Spec matching.** An event matches a spec definition when:
- its leading topics equal the definition's `prefix_topics`;
- the topic count fits the definition;
- the data fits its `data_format`.

Every value must also fit its declared type. If anything doesn't fit, the definition is skipped rather than half-applied.

Map-format events from soroban-sdk 28+ leave out void fields. A missing field decodes as `null`, but only when its type is optional.

Typed values follow the generic conventions, plus:

| Spec type | JSON |
|---|---|
| named struct | object |
| tuple struct | array |
| enum, error enum | case name, e.g. `"Gold"` |
| union | `"Case"` for unit cases, `{"Case": [values…]}` otherwise |
| option | value or `null` |
| result | `{"ok": v}` or `{"error": v}` |

**Token shapes.** The token decoder accepts both pre- and post-CAP-67 shapes:
- `mint`, `clawback` and `set_authorized` with or without the admin topic;
- `transfer` and `mint` data as a plain `i128` amount or as `{amount, to_muxed_id}`;
- the trailing SAC asset topic (`native` or `CODE:ISSUER`).

`fee` events are emitted only by the native XLM contract. Their amount is positive when a fee is charged and negative when it is refunded.

**Specs and upgrades.** On first sight of a registered contract, Tide reads its instance with RPC `getLedgerEntries`. That gives one of three executable kinds:

- **WASM:** Tide fetches the code and stores the spec by WASM hash in `wasm_specs`. Specs are shared by every contract running the same code.
- **Stellar Asset Contract:** no WASM, so token decoding applies.
- **CAP-85 external reference:** the WASM hash is read from the owner contract's `ExecutableTag` storage entry.

After that, Tide follows changes in the ledger metadata rather than polling:
- writes to a watched contract's instance (upgrades);
- writes to the CAP-85 tag entries it depends on;
- WASM uploaded in the same page, from which specs are taken directly.

Within a transaction, an operation's events are decoded before its state changes apply. So events emitted by an `upgrade` call still decode with the old code, and later operations use the new code. Each event stores the `wasm_hash` it was decoded with. Each contract's executable history is in `contract_executables`, marked as read from current RPC state (`rpc`) or from ledger metadata (`ledger`).

**Known limits:**
- **Starting in the past:** a contract's first executable comes from *current* RPC state. If Tide starts from a past ledger and the contract was upgraded in between, events before that upgrade decode with the newer spec. Usually that means a spec mismatch and a fallback to `token` or `generic`. Phase (e) backfill will resolve history from the ledgers themselves.
- **Switching to an external reference mid-page:** if a contract switches to a CAP-85 reference, writes to that reference's tag in the same page are missed. Its value is read from RPC instead.
- **Missing code:** WASM that RPC no longer has (for example, archived) and that isn't in the page means generic decoding for that code, logged as a warning.

### Generic JSON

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

## API

`tide serve` exposes:

| Method and path | Purpose |
|---|---|
| `GET /health` | Database reachability and each network's last ledger and lag. Returns 503 if Postgres is unreachable. No auth |
| `GET /openapi.json` | OpenAPI 3.1 document (also `tide openapi`). No auth |
| `POST /v1/contracts` | Register a contract, or replace its topic filters. Returns 201 if new, 200 if it already existed |
| `GET /v1/contracts` | List registered contracts and the code they run |
| `GET`, `DELETE /v1/contracts/{network}/{contract_id}` | Get one, or unregister it (stored events are kept) |
| `GET /v1/contracts/{network}/{contract_id}/spec` | Decoded spec, its event names, and the executable history |
| `GET /v1/specs/{wasm_hash}` | A stored spec by WASM hash |
| `GET /v1/events` | Query stored events, paginated |
| `GET /v1/events/stream` | Live events as Server-Sent Events |

Requests under `/v1` need `Authorization: Bearer <token>` when `TIDE_API_TOKENS` is set. Errors are JSON: `{"error": {"code": "bad_request", "message": "..."}}`.

```sh
H='Authorization: Bearer devtoken'
curl -XPOST localhost:8080/v1/contracts -H "$H" -H 'content-type: application/json' \
  -d '{"network":"testnet","contract_id":"CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
       "topic_filters":[["transfer","**"]]}'
curl -H "$H" 'localhost:8080/v1/events?network=testnet&name=transfer&limit=10'
curl -N -H "$H" 'localhost:8080/v1/events/stream?network=testnet&contract=CDLZ…'
```

### Topic filters

A registration can limit which events are stored. The syntax and meaning are the same as Stellar RPC `getEvents`, except that segments are written in Tide's generic JSON form rather than base64 XDR:

- each segment matches one topic exactly (`"transfer"`, `"GABC…"`, `3`);
- `"*"` matches any single topic;
- a trailing `"**"` matches any number of remaining topics, including none;
- without `"**"`, the event must have exactly as many topics as the filter has segments.

An event is stored if it matches any filter, and an empty list stores every event. Changes apply from the next page the ingester commits; events that were already stored, or skipped, stay that way. Filtered-out events still take up their `event_index`, so ids match RPC's numbering.

### Event ids and pagination

An event's `id` is `ledger-tx_index-event_index`, for example `6141489-0-3`. It is unique within a network and sorts in chain order, and it is the pagination cursor.

`GET /v1/events` takes:

| Parameter | Meaning |
|---|---|
| `network` | Required |
| `contract` | Contract address |
| `name` | First topic as text |
| `topic0` … `topic3` | Exact match on that topic. Plain text matches a symbol or string. A value that parses as JSON (`3`, `true`, `"3"`) is matched as that JSON value |
| `from_ledger`, `to_ledger` | Inclusive ledger range |
| `from_time`, `to_time` | Inclusive ledger close time range (RFC 3339) |
| `order` | `asc` (default) or `desc` |
| `limit` | 1 to 1000, default 100 |
| `cursor` | The previous page's `next_cursor`. `next_cursor` is absent on the last page |
| `include_xdr` | Adds base64 `ContractEvent` XDR as `xdr` |

Pagination is keyset-based, on `(ledger, tx_index, event_index)`. Pages stay stable while new events arrive: an ascending walk picks them up at the end.

### Live stream

`GET /v1/events/stream` takes the same filters (except range, order and limit) and sends one SSE message per event: `event: event`, `id: <event id>`, and `data: <event JSON>`. Comments are sent every 15 seconds to keep the connection alive.

- **Starting point.** By default the stream starts with events stored after you connect. To start after a known event, pass `after=<id>` or the `Last-Event-ID` header (the header wins).
- **Resuming.** Browsers' `EventSource` resends `Last-Event-ID` when it reconnects, so a dropped connection resumes with no gap and no repeats. If the resume point is old, the stream replays stored history first, in order, then continues live.
- **How it is fed.** The ingester sends a Postgres `NOTIFY` when it commits a page, and each stream then reads from the database. Streams also re-check every `TIDE_STREAM_POLL_MS`, so a lost notification only delays events. Any number of API replicas can serve streams.
- **Ordering.** Events arrive in id order. This relies on one ingester per network committing ledgers in sequence, which the cursor guard enforces. Events written later for older ledgers, such as by the phase (e) backfill, will not appear on a stream that has already passed them. Query for them instead.

The OpenAPI document describes the stream's data as an `EventDto`. OpenAPI 3.1 has no way to describe the individual messages in an event stream.

## Storage

`events` is range-partitioned on `ledger`, with 1,000,000 ledgers per partition (about two months). Partitions are created on demand, in the same transaction as the first insert into them.

## Development

```sh
cargo test --workspace                                  # needs Docker (testcontainers Postgres)
cargo clippy --workspace --all-targets -- -D warnings   # unwrap/expect/panic are denied outside tests
```

Tests include:
- two real testnet ledgers (`crates/ingest/tests/data`), cross-checked event for event against RPC `getEvents`;
- API tests over real HTTP: auth, registration, pagination walks, filters, and SSE tail, resume and polling fallback;
- fake-RPC tests for restart and resume, a forked chain, a gap behind retention, wrong-network detection, and cancellation;
- two real soroban-sdk contracts (`testdata/contracts`): v1 has typed events and v2 changes them. The emitted events and WASMs are checked in under `crates/decode/tests/data`. They test spec decoding (nested structs, unions, enums, u128/i128/u256 limits, sparse maps) and an upgrade in the middle of a transaction, end to end through Postgres.

To regenerate the contract fixtures, run `testdata/contracts/build.sh`; it needs the `wasm32v1-none` target. The contracts use soroban-sdk 25.3.0 because 26+ only builds through `stellar contract build`, which shakes the spec.
