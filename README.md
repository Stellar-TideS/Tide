# Tide

Soroban event indexer and webhook service for Stellar. You register a contract ID, and Tide decodes, stores and serves its events.

Status: **phase (d)**:
- **(a)** live ingestion and generic decoding;
- **(b)** spec-based decoding, upgrade tracking and standard token events;
- **(c)** HTTP query API, live Server-Sent Events stream and OpenAPI;
- **(d)** webhooks: signed, ordered, at-least-once delivery with retries, dead letters and replay.

Data lake backfill and multi-tenancy come in later phases.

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
| `tide-webhooks` | Delivery worker, payload signing, secrets at rest, endpoint address checks |
| `tide-api` | HTTP API (axum), SSE stream, webhook management, OpenAPI (utoipa) |
| `tide-cli` | The `tide` binary |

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

To serve the API: `cargo run -p tide-cli -- serve` (see [API](#api)). To deliver webhooks: `cargo run -p tide-cli -- worker` (see [Webhooks](#webhooks)). Ingester, API and worker are separate processes and can be scaled independently; they share only Postgres.

To run Tide in Docker against public testnet, set `TIDE_SECRET_KEY` (for example `export TIDE_SECRET_KEY=$(openssl rand -hex 32)`) and run `docker compose --profile app up -d`. This starts the ingester, the API on `:8080` and the webhook worker.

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
| `TIDE_SECRET_KEY` | (unset) | 32-byte key, as 64 hex characters or base64, that encrypts webhook secrets at rest. API and worker need the same key. Without it the API answers 503 on `/v1/webhooks` and the worker refuses to start |
| `TIDE_WEBHOOK_BLOCK_PRIVATE` | `false` | Refuse webhook endpoints on loopback, private, link-local and other reserved addresses (API and worker). Turn it on in any shared deployment |
| `TIDE_WEBHOOK_CONCURRENCY` | 32 | Subscriptions one worker delivers to at once |
| `TIDE_WEBHOOK_TIMEOUT_SECS` | 10 | Connect and request timeout per attempt |
| `TIDE_WEBHOOK_MAX_ATTEMPTS` | 12 | Attempts per event before it is dead-lettered |
| `TIDE_WEBHOOK_BACKOFF_BASE_MS` / `TIDE_WEBHOOK_BACKOFF_CAP_SECS` | 5000 / 3600 | Retry backoff: base × 2^(attempt−1), capped, with jitter |
| `TIDE_WEBHOOK_DISABLE_AFTER` | 50 | Consecutive failed attempts that disable a subscription |
| `TIDE_WEBHOOK_RETAIN_DAYS` | 7 | Days to keep delivered queue rows and the delivery log |
| `TIDE_WEBHOOK_DRAIN_SECS` | 30 | On shutdown, how long in-flight deliveries may take to finish |
| `TIDE_WORKER_METRICS_ADDR` | `0.0.0.0:9102` | Worker Prometheus endpoint |
| `TIDE_LOG_FORMAT` | `text` | `text` or `json` |
| `RUST_LOG` | `info` | Log filter |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (unset) | If set, traces are exported over OTLP/HTTP (try `docker compose --profile observability up -d`) |

### Metrics

Ingest metrics are labelled by `network`.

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
| `tide_webhook_enqueued_total` | Deliveries queued by the ingester |
| `tide_webhook_attempts_total{result}` | Delivery attempts; `result` is `delivered`, `retry` or `dead` |
| `tide_webhook_attempt_seconds` | Delivery attempt duration |
| `tide_webhook_queue_pending`, `tide_webhook_queue_dead` | Deliveries waiting, and dead-lettered (also in `GET /health`) |
| `tide_webhook_disabled_total` | Subscriptions disabled by the worker |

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
| `GET /health` | Database reachability, each network's last ledger and lag, and the webhook queue depth. Returns 503 if Postgres is unreachable. No auth |
| `GET /openapi.json` | OpenAPI 3.1 document (also `tide openapi`). No auth |
| `POST /v1/contracts` | Register a contract, or replace its topic filters. Returns 201 if new, 200 if it already existed |
| `GET /v1/contracts` | List registered contracts and the code they run |
| `GET`, `DELETE /v1/contracts/{network}/{contract_id}` | Get one, or unregister it (stored events are kept) |
| `GET /v1/contracts/{network}/{contract_id}/spec` | Decoded spec, its event names, and the executable history |
| `GET /v1/specs/{wasm_hash}` | A stored spec by WASM hash |
| `GET /v1/events` | Query stored events, paginated |
| `GET /v1/events/stream` | Live events as Server-Sent Events |
| `/v1/webhooks…` | Webhook subscriptions, delivery log, dead letters and replay (see [Webhooks](#webhooks)) |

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

## Webhooks

A webhook subscription sends a registered contract's events to an HTTP endpoint. Each subscription has one URL, one contract and its own filters, queue and signing secret.

| Method and path | Purpose |
|---|---|
| `POST /v1/webhooks` | Create. The response includes the signing `secret`; it is shown only here and on rotation |
| `GET /v1/webhooks?network=` | List |
| `GET`, `PATCH`, `DELETE /v1/webhooks/{id}` | Get; change URL, filters or state, or rotate the secret; delete with its queue and log |
| `GET /v1/webhooks/{id}/deliveries` | Delivery log: every attempt, newest first, with status code, error and duration. Page with `before=<id>` |
| `GET /v1/webhooks/{id}/dead-letters` | Events that ran out of attempts, oldest first |
| `POST /v1/webhooks/{id}/dead-letters/replay` | Queue every dead letter again |
| `POST /v1/webhooks/{id}/replay` | Queue stored events in `{"from_ledger", "to_ledger"}` again, through the current filters |

```sh
curl -XPOST localhost:8080/v1/webhooks -H "$H" -H 'content-type: application/json' -d '{
  "network": "testnet",
  "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
  "url": "https://example.com/hooks/tide",
  "topic_filters": [["transfer", "**"]],
  "field_filters": [{"path": "fields.amount", "op": "gte", "value": "10000000000"}]
}'
curl -XPATCH localhost:8080/v1/webhooks/1 -H "$H" -H 'content-type: application/json' \
  -d '{"enabled": true}'            # or {"rotate_secret": true}, {"url": "..."}, ...
```

### Filters

`topic_filters` work exactly like [registration topic filters](#topic-filters). An event must match one of them; an empty list matches everything.

`field_filters` are conditions on the decoded event, and an event must match all of them (at most 16):

- `path` is dot-separated and starts at `topics`, `data` or `fields`: `fields.amount`, `topics.1`, `data.0.to`. Numeric segments index arrays.
- `op` is one of `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` (`value` is an array) or `exists` (`value` is `true`, `false` or omitted).
- Integers compare numerically whether they are JSON numbers or decimal strings, so `i128` and `u256` amounts work.
- A missing path never matches, except `exists: false`.

Filters are applied when events are queued. A change affects events committed after it; `replay` applies the current filters to stored events.

### Payload and signature

Each event is one `POST` with a JSON body:

```json
{"id": "testnet:6141489-0-3", "type": "event", "subscription_id": 1, "event": { …same EventDto as the query API… }}
```

| Header | Value |
|---|---|
| `Tide-Signature` | `t=<unix seconds>,v1=<hex HMAC-SHA256>` |
| `Idempotency-Key` | `{network}:{event id}`, the same as the body's `id` |
| `Tide-Event-Id` | Event id |
| `Tide-Delivery-Attempt` | 1 on the first attempt |
| `Tide-Subscription-Id` | Subscription id |

To verify, compute HMAC-SHA256 over `"{t}.{raw body}"` with the whole secret string (`whsec_…`, as UTF-8) as the key. Compare it with `v1` in constant time, and reject `t` that is too far from your clock (5 minutes is typical) to block replays. Verify against the raw bytes; re-serialized JSON will not match.

```python
mac = hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()
ok = hmac.compare_digest(mac, v1) and abs(time.time() - int(t)) < 300
```

Secrets are stored encrypted with ChaCha20-Poly1305 under `TIDE_SECRET_KEY`. Rotating a secret takes effect at once, without overlap, so roll out the new secret on the receiver first if you can accept failed attempts in between (they are retried).

### Delivery guarantees

- **At least once.** An event is queued in the same transaction that stores it, so nothing is lost between ingesting and delivering. A crash between sending and recording an attempt means the event is sent again. Deduplicate on `Idempotency-Key`; it is the same across retries and replays.
- **In order per subscription.** A subscription's events go out one at a time in event id order, and a failing event holds back later ones until it succeeds or is dead-lettered. Different subscriptions are independent, so one slow endpoint does not delay the others.
- **Success** is any 2xx response. Redirects are not followed.
- **Retries.** Other responses, timeouts and connection errors are retried with exponential backoff and jitter. A `Retry-After` header in seconds lengthens the wait, up to the cap. After `TIDE_WEBHOOK_MAX_ATTEMPTS` attempts the event is dead-lettered and the queue moves on.
- **Disabling.** `410 Gone`, or `TIDE_WEBHOOK_DISABLE_AFTER` failed attempts in a row, disables the subscription and records why (`disabled_reason`). A disabled subscription queues no new events; its pending ones stay queued and go out once it is re-enabled with `{"enabled": true}`.
- **Scaling.** Any number of workers can run. Each subscription is leased to one worker at a time, and the lease is renewed before every request; if a worker dies, its leases expire after a minute and another worker takes over.
- **Shutdown.** On SIGTERM the worker starts no new deliveries and gives in-flight ones `TIDE_WEBHOOK_DRAIN_SECS` to finish.
- **Waking.** The worker wakes on the ingester's `NOTIFY`, and polls every second for retries that are due.
- **Endpoint safety.** With `TIDE_WEBHOOK_BLOCK_PRIVATE`, URLs are checked when they are saved and again at every connection, after DNS resolution, so a host name that later resolves to an internal address is still refused.

## Storage

`events` is range-partitioned on `ledger`, with 1,000,000 ledgers per partition (about two months). Partitions are created on demand, in the same transaction as the first insert into them.

## Development

```sh
cargo test --workspace                                  # needs Docker (testcontainers Postgres)
cargo clippy --workspace --all-targets -- -D warnings   # unwrap/expect/panic are denied outside tests
```

Tests include:
- two real testnet ledgers (`crates/ingest/tests/data`), cross-checked event for event against RPC `getEvents`;
- API tests over real HTTP: auth, registration, pagination walks, filters, SSE tail, resume and polling fallback, and the webhook lifecycle;
- webhook delivery against mock endpoints: ordering and signatures, retries with backoff, dead letters and replay, disabling, graceful shutdown, two workers on one queue, and private address blocking;
- fake-RPC tests for restart and resume, a forked chain, a gap behind retention, wrong-network detection, and cancellation;
- two real soroban-sdk contracts (`testdata/contracts`): v1 has typed events and v2 changes them. The emitted events and WASMs are checked in under `crates/decode/tests/data`. They test spec decoding (nested structs, unions, enums, u128/i128/u256 limits, sparse maps) and an upgrade in the middle of a transaction, end to end through Postgres.

To regenerate the contract fixtures, run `testdata/contracts/build.sh`; it needs the `wasm32v1-none` target. The contracts use soroban-sdk 25.3.0 because 26+ only builds through `stellar contract build`, which shakes the spec.
