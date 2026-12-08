# Tide

Soroban event indexer and webhook service for Stellar. You register a contract ID, and Tide decodes, stores and serves its events.

Status: **phase (e)**:
- **(a)** live ingestion and generic decoding;
- **(b)** spec-based decoding, upgrade tracking and standard token events;
- **(c)** HTTP query API, live Server-Sent Events stream and OpenAPI;
- **(d)** webhooks: signed, ordered, at-least-once delivery with retries, dead letters and replay;
- **(e)** history from the Stellar ledger data lake: backfill jobs, and live ingestion that reads past RPC retention.

Multi-tenancy comes in phase (f).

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
| `tide-ingest` | RPC and data lake clients, ledger checks, executable resolution, the per-network ingest loop, backfill jobs |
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

To serve the API: `cargo run -p tide-cli -- serve` (see [API](#api)). To deliver webhooks: `cargo run -p tide-cli -- worker` (see [Webhooks](#webhooks)). To index past events: `cargo run -p tide-cli -- backfill run` (see [Backfill](#backfill)). Ingester, API, worker and backfill runner are separate processes and can be scaled independently; they share only Postgres.

To run Tide in Docker against public testnet, set `TIDE_SECRET_KEY` (for example `export TIDE_SECRET_KEY=$(openssl rand -hex 32)`) and run `docker compose --profile app up -d`. This starts the ingester and backfill runner (both reading the public data lake when they need history), the API on `:8080` and the webhook worker.

`docker compose --profile local up -d quickstart` starts a standalone network with RPC at `http://localhost:8000/rpc`. To index it, use network `local` and set `TIDE_LOCAL_RPC_URL=http://localhost:8000/rpc`. Tide checks that the RPC reports the standalone passphrase, `Standalone Network ; February 2017`.

### Configuration

| Env var | Default | Meaning |
|---|---|---|
| `TIDE_DATABASE_URL` | (none) | Postgres URL (required) |
| `TIDE_TESTNET_RPC_URL` / `TIDE_MAINNET_RPC_URL` / `TIDE_LOCAL_RPC_URL` | (none) | Each network with a URL is ingested; they can all run at once |
| `TIDE_{TESTNET,MAINNET,LOCAL}_START_LEDGER` | latest | First ledger, used only when there is no cursor yet |
| `TIDE_BATCH_SIZE` | 10 | Ledgers per `getLedgers` call (a mainnet ledger is about 1 MB of XDR) |
| `TIDE_POLL_INTERVAL_MS` | 2000 | Wait between polls once caught up |
| `TIDE_{TESTNET,MAINNET,LOCAL}_DATALAKE_URL` | (unset) | Ledger data lake for that network (ingester and backfill runner): `public` for the public AWS bucket, or an `s3://`, `gs://`, `http(s)://` or `file://` URL of a Galexie bucket. See [Data lake](#data-lake) |
| `TIDE_BACKFILL_BATCH_SIZE` | 64 | Ledgers per backfill page (one commit) |
| `TIDE_BACKFILL_METRICS_ADDR` | `0.0.0.0:9103` | Backfill runner Prometheus endpoint |
| `TIDE_METRICS_ADDR` | `0.0.0.0:9100` | Ingester Prometheus endpoint, `/metrics` |
| `TIDE_API_ADDR` | `0.0.0.0:8080` | API listen address |
| `TIDE_API_TOKENS` | (unset) | Comma-separated bearer tokens for `/v1` in single-tenant mode. Unset means no authentication (logged as a warning) |
| `TIDE_MULTI_TENANT` | `false` | Hosted mode: `/v1` accepts only tenant API keys, scopes everything to the key's tenant, and applies plan quotas and rate limits. See [Tenants](#tenants-quotas-and-metering) |
| `TIDE_RETENTION_INTERVAL_SECS` | 3600 | How often the ingester deletes events past retention; 0 disables |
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
| `tide_ingest_errors_total{kind}` | Failed steps. `kind` is one of `rpc`, `store`, `continuity`, `behind_retention`, `rpc_behind_cursor`, `lake`, `not_in_lake` |
| `tide_ingest_lake_ledgers_total` | Ledgers live ingestion read from the data lake |
| `tide_backfill_ledgers_total`, `tide_backfill_events_total` | Ledgers read and events found by backfill jobs |
| `tide_backfill_errors_total` | Failed backfill steps (retried with backoff) |
| `tide_backfill_jobs{status}` | Jobs `pending`, `running` or `failed` (not labelled by network) |
| `tide_http_requests_total{method,route,status}` | API requests (not labelled by network) |
| `tide_http_request_seconds{method,route}` | API time to response headers |
| `tide_webhook_enqueued_total` | Deliveries queued by the ingester |
| `tide_webhook_attempts_total{result}` | Delivery attempts; `result` is `delivered`, `retry` or `dead` |
| `tide_webhook_attempt_seconds` | Delivery attempt duration |
| `tide_webhook_queue_pending`, `tide_webhook_queue_dead` | Deliveries waiting, and dead-lettered (also in `GET /health`) |
| `tide_webhook_disabled_total` | Subscriptions disabled by the worker |
| `tide_retention_deleted_events_total` | Events deleted past retention |

### Failure behaviour

| Situation | What Tide does |
|---|---|
| RPC down or timing out | Retries with exponential backoff and jitter (capped at 60 s). The cursor does not move. |
| Ledger fails a hash, chaining or sequence check | Rejects the page, logs it, counts it as `continuity` and retries. |
| Cursor older than RPC retention | With a data lake: reads the missing ledgers from the lake, with the same checks, and switches back to RPC once inside its window. Without one: raises the `behind_retention` error and sets `tide_ingest_stalled=1`. It never skips ahead. |
| Data lake does not have the next ledger yet, while RPC no longer has it | Raises `not_in_lake` and retries. |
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
- **Starting live ingestion in the past:** a contract's first executable comes from *current* RPC state. If live ingestion starts from a past ledger and the contract was upgraded in between, events before that upgrade decode with the newer spec. Usually that means a spec mismatch and a fallback to `token` or `generic`. To index history, use a [backfill job](#backfill) instead: it works out past executables from the ledgers themselves.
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
| `POST /v1/contracts` | Register a contract, or replace its topic filters. Returns 201 if new, 200 if it already existed. With `start_ledger`, also queues a backfill job (its id is returned as `backfill_job`) |
| `GET /v1/contracts` | List registered contracts and the code they run |
| `GET`, `DELETE /v1/contracts/{network}/{contract_id}` | Get one, or unregister it (stored events are kept) |
| `GET /v1/contracts/{network}/{contract_id}/spec` | Decoded spec, its event names, and the executable history |
| `GET /v1/specs/{wasm_hash}` | A stored spec by WASM hash |
| `GET /v1/events` | Query stored events, paginated |
| `GET /v1/events/stream` | Live events as Server-Sent Events |
| `/v1/webhooks…` | Webhook subscriptions, delivery log, dead letters and replay (see [Webhooks](#webhooks)) |
| `/v1/backfills…` | Backfill jobs (see [Backfill](#backfill)) |
| `GET /v1/account`, `GET /v1/usage`, `/v1/keys…` | The caller's tenant, plan, usage and API keys (see [Tenants](#tenants-quotas-and-metering)) |

Requests under `/v1` need `Authorization: Bearer <token>` when `TIDE_API_TOKENS` is set (or a tenant API key in [multi-tenant mode](#tenants-quotas-and-metering)). Errors are JSON: `{"error": {"code": "bad_request", "message": "..."}}`. Codes: `bad_request` (400), `unauthorized` (401), `forbidden` and `quota_exceeded` (403), `not_found` (404), `rate_limited` and `quota_exceeded` (429), `unavailable` (503), `internal` (500).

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
- **Ordering.** Events arrive in id order. This relies on one ingester per network committing ledgers in sequence, which the cursor guard enforces. Events written later for older ledgers, such as by a [backfill job](#backfill), will not appear on a stream that has already passed them. Query for them instead.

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

## Backfill

RPC keeps about 7 days of ledgers. Older history comes from the **Stellar ledger data lake**, the `LedgerCloseMeta` files Galexie writes to object storage.

### Data lake

Set `TIDE_<NETWORK>_DATALAKE_URL` for each network:

- `public` is the public AWS bucket `s3://aws-public-blockchain/v1.1/stellar/ledgers/{pubnet,testnet}`, read without credentials. Testnet is stored in one folder per network reset (`testnet/2025-12-18/`, …); Tide uses the newest one, which is the current testnet.
- Your own Galexie bucket: `s3://bucket/prefix`, `gs://bucket/prefix`, `https://host/prefix` or `file:///path`. S3 and GCS use the standard credentials (`AWS_ACCESS_KEY_ID`/`AWS_REGION`…, `GOOGLE_APPLICATION_CREDENTIALS`…) when set, and unsigned requests otherwise.

Tide reads the lake's `.config.json` and refuses a lake whose network passphrase is not the network's. It supports any `ledgersPerBatch` and `batchesPerPartition`. Objects are found by key, `{FFFFFFFF-start:08X}--{start}[-{end}].xdr.zst` under partition folders, and each is a zstd-compressed `LedgerCloseMetaBatch`. Lake content is treated as untrusted, exactly like RPC: header hashes are recomputed and every ledger must chain to the one before it. On real testnet ledgers, a backfill from the public lake matched RPC `getEvents` event for event.

The data lake is used in two places:

- **Live ingestion** reads from the lake whenever its cursor is older than RPC's oldest ledger (after downtime, or when `TIDE_*_START_LEDGER` is in the past). It goes back to RPC once it is `retention_margin` (120) ledgers inside the RPC window. These ledgers go through the normal pipeline: chained to the cursor, delivered to webhooks and streams, in order. Nothing is skipped: if the lake does not have a ledger yet, ingestion waits.
- **Backfill jobs** read one contract's history (below). Without a lake, jobs can still use RPC for ranges inside its retention window.

### Jobs

A backfill job indexes one registered contract's events over a ledger range. Jobs are created:

- by registering with a start ledger: `POST /v1/contracts` with `"start_ledger": N` (and optionally `"backfill_webhooks": true`);
- with `POST /v1/backfills` `{"network", "contract_id", "from_ledger", "to_ledger"?, "deliver_webhooks"?}`;
- from the CLI: `tide backfill add testnet C… --from N [--to M] [--webhooks]`.

Without `to_ledger`, a job ends just before **`live_from`**, the first ledger live ingestion read with the contract registered. Tide records `live_from` in the same transaction as that page. So backfill and live ingestion meet exactly, with no gap and no overlap, even when a page was already in flight at registration. The job waits until live ingestion has picked the contract up.

`tide backfill run` runs the jobs; any number of runners can share the queue (each job is leased to one runner at a time). Other commands: `tide backfill list`, `cancel <id>`, `retry <id>`.

| Method and path | Purpose |
|---|---|
| `POST /v1/backfills` | Queue a job for a registered contract |
| `GET /v1/backfills?network=&before=&limit=` | Jobs, newest first |
| `GET /v1/backfills/{id}` | A job: status, `next_ledger`, `progress`, `events_stored`, last `error` |
| `DELETE /v1/backfills/{id}` | Cancel; pages already stored are kept |
| `POST /v1/backfills/{id}/retry` | Resume a failed or cancelled job where it stopped |

**How a job decodes history.** A job walks its range from the newest ledger down, one page (`TIDE_BACKFILL_BATCH_SIZE` ledgers) at a time.

- The contract's executable at the top of the range is known from its recorded history.
- Each upgrade in the ledger metadata carries the previous instance (its `State` pre-image). Walking back through those gives the code in effect at the start of each page. The page is then decoded forwards, so every event uses the code that emitted it, even across upgrades Tide never saw live.
- Upgrades found this way are added to the contract's executable history with source `backfill`. The current executable is not changed.
- Code uploaded inside the range is found after the later events that needed it, because pages run newest first. So when a job finishes, it re-decodes the range's events whose code now has a spec with events.

**Guarantees.**

- **Resuming.** Each page commits with the job's progress and executable state, so a job resumes where it stopped after a crash, a restart or a retry.
- **Idempotent.** Events already stored are left as they are, and a repeated job stores nothing new.
- **Failures.** A failed step is retried with backoff (5 s doubling, up to 10 minutes). After 10 consecutive failures the job is `failed` with its error, and `POST …/retry` resumes it.
- **Webhooks are opt-in per job.** With `deliver_webhooks`, the job's events are queued for the contract's active subscriptions when the job finishes. This is one transaction, so they go out in event order among themselves. They arrive after newer live events that were already delivered, and events already queued are not queued twice. Without it, backfilled events are only stored and queryable.
- **Streams** don't replay backfilled events (see [Live stream](#live-stream)).

**Known limits.**

- **Chain anchoring.** A job checks that its ledgers chain to each other. Their link to the live chain isn't checked, because Tide stores only the cursor's hash. Gap filling during live ingestion *is* chained to the cursor.
- **Code that can't be found.** Code archived on RPC and not uploaded inside the range can't be found, and its events decode as `token` or `generic`.

## Tenants, quotas and metering

Tide runs in one of two modes.

- **Single-tenant (default, self-hosted).** Everything belongs to the built-in tenant `default`, on the plan `unlimited`. `TIDE_API_TOKENS` authenticates as before. There are no limits and no billing. Indexed and backfilled events are still counted, which is harmless.
- **Multi-tenant (`TIDE_MULTI_TENANT=true`, hosted).** `/v1` accepts only tenant API keys. Each key sees only its tenant's contracts, events, webhooks and backfill jobs; another tenant's ids answer 404. Plan quotas and rate limits apply, and API requests are metered.

### Operating

```sh
tide plans set starter --max-contracts 10 --max-webhooks 10 \
  --max-events-per-month 1000000 --rate-limit-per-sec 20 --rate-limit-burst 40 --retention-days 30
tide tenants create acme --plan starter            # --retention-days overrides the plan's
tide keys create acme --name ci                    # prints the key once
tide contracts add testnet C… --tenant acme
tide tenants set acme --plan pro | --suspend | --activate | --retention-days 90 | --clear-retention
tide tenants usage acme --months 3                 # for billing
tide keys list acme; tide keys revoke <id>
```

A plan limit left out is unlimited. `tide plans set` replaces the whole plan.

### API keys

Keys look like `tide_<12 hex>_<secret>`. Only the SHA-256 of the key is stored, and the key is looked up by its prefix. Tenants manage their own keys with `GET`/`POST /v1/keys` and `DELETE /v1/keys/{id}`. The key is shown only in the `POST` response.

Each API process caches a verified key and its tenant for up to 30 seconds. So a revocation, suspension or plan change takes up to 30 seconds to apply on other API processes. A revocation through the API applies at once on the process that served it.

### Registrations

Tenants register contracts independently, each with its own topic filters. Tide indexes a contract once, with the union of all its tenants' filters (every event if any tenant has none). It stops watching the contract when the last tenant removes it.

A tenant's topic filters decide what it is metered for and what its webhooks can receive. Queries and streams return every stored event of the tenant's contracts, which can include events indexed for another tenant's wider filters.

### Quotas

| Limit | Enforcement |
|---|---|
| `max_contracts`, `max_webhooks` | Checked when one is created: 403 `quota_exceeded` |
| `max_events_per_month` | Counts `events_indexed` + `events_backfilled` in the current calendar month (UTC). Once reached, `GET /v1/events` and the stream answer 429 `quota_exceeded`, webhook replays are refused, the tenant's new events are not queued for its webhooks, and its backfill jobs wait. Contract, webhook and key management keep working. Everything resumes on the 1st, or when the plan changes |
| `rate_limit_per_sec`, `rate_limit_burst` | Token bucket per tenant, per API process. Over the limit: 429 `rate_limited` with `Retry-After` |
| `retention_days` | See below |

Quotas are soft at the edges. The page that crosses the monthly quota is still delivered. Concurrent creates can pass the count check together. The stream checks the quota when it connects. Usage keeps being counted past the quota, so overage can be billed.

A suspended tenant's requests get 403 `forbidden`. Its webhooks are neither queued nor delivered, and its backfill jobs wait.

### Metering

`usage_counters` holds one row per tenant, month and metric. It is updated in the same transaction as the work it counts:

| Metric | Counted when |
|---|---|
| `events_indexed` | A live page commits: one per stored event matching one of the tenant's registrations (its own filters) |
| `events_backfilled` | A page of the tenant's backfill job commits |
| `webhook_deliveries` | A delivery to one of the tenant's webhooks succeeds |
| `api_requests` | Multi-tenant mode only. Buffered in each API process and written every 5 s and at shutdown |

`GET /v1/account` returns the plan, its limits, the counts of contracts and webhooks, and this month's usage. `GET /v1/usage?from=YYYY-MM&to=YYYY-MM` returns usage by month (default: the last 12 months).

### Retention

A tenant's retention is its own `retention_days`, else its plan's, else unlimited.

- **Queries and streams.** They never return events older than the caller's retention.
- **Deletion.** `tide ingest` deletes, every `TIDE_RETENTION_INTERVAL_SECS` and in batches of 10,000, events past the retention of **every** tenant that registers their contract. One tenant that keeps a contract forever keeps its events.
- **Unregistered contracts.** Events of contracts no tenant registers any more are kept, so a tenant that registers the contract again sees its history.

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
- data lake reads from local Galexie-layout directories (partitions, multi-ledger batches, newest testnet folder, wrong network); live ingestion filling a retention gap from the lake, then switching back to RPC;
- backfill jobs: an upgrade never seen live is decoded correctly on both sides (even mid-transaction) across pages; `live_from` hand-off; opt-in webhooks queued in order; idempotent re-runs; RPC-only ranges and failure reporting;
- `cargo test -p tide-ingest --test public_lake -- --ignored` reads the public testnet lake and checks it against RPC (needs network access);
- webhook delivery against mock endpoints: ordering and signatures, retries with backoff, dead letters and replay, disabling, graceful shutdown, two workers on one queue, and private address blocking;
- fake-RPC tests for restart and resume, a forked chain, a gap behind retention, wrong-network detection, and cancellation;
- two real soroban-sdk contracts (`testdata/contracts`): v1 has typed events and v2 changes them. The emitted events and WASMs are checked in under `crates/decode/tests/data`. They test spec decoding (nested structs, unions, enums, u128/i128/u256 limits, sparse maps) and an upgrade in the middle of a transaction, end to end through Postgres.

To regenerate the contract fixtures, run `testdata/contracts/build.sh`; it needs the `wasm32v1-none` target. The contracts use soroban-sdk 25.3.0 because 26+ only builds through `stellar contract build`, which shakes the spec.
