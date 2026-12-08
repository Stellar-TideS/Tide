-- Contracts whose events are indexed, per network.
CREATE TABLE contracts (
    network     TEXT        NOT NULL CHECK (network IN ('mainnet', 'testnet')),
    contract_id TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (network, contract_id)
);

-- Last fully committed ledger per network. Hash anchors the continuity check.
CREATE TABLE ingest_cursors (
    network     TEXT        PRIMARY KEY CHECK (network IN ('mainnet', 'testnet')),
    ledger      BIGINT      NOT NULL CHECK (ledger > 0),
    ledger_hash BYTEA       NOT NULL CHECK (length(ledger_hash) = 32),
    close_time  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Events, partitioned by ledger range. Partitions are created on demand by the store.
-- (ledger, tx_index, event_index) is the event's position in the ledger; it is stable
-- regardless of which contracts are watched.
CREATE TABLE events (
    network       TEXT        NOT NULL,
    ledger        BIGINT      NOT NULL,
    tx_index      INTEGER     NOT NULL,
    event_index   INTEGER     NOT NULL,
    op_index      INTEGER,
    stage         TEXT        NOT NULL,
    contract_id   TEXT        NOT NULL,
    tx_hash       BYTEA       NOT NULL,
    tx_successful BOOLEAN     NOT NULL,
    close_time    TIMESTAMPTZ NOT NULL,
    event_type    TEXT        NOT NULL,
    name          TEXT,
    topics        JSONB       NOT NULL,
    data          JSONB       NOT NULL,
    event_xdr     BYTEA       NOT NULL,
    wasm_hash     BYTEA,
    decode_mode   TEXT        NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (network, ledger, tx_index, event_index)
) PARTITION BY RANGE (ledger);

CREATE INDEX events_contract_idx ON events (network, contract_id, ledger, tx_index, event_index);
CREATE INDEX events_close_time_idx ON events (network, close_time);
