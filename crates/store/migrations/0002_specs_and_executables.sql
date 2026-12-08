-- Allow the standalone local network.
ALTER TABLE contracts DROP CONSTRAINT contracts_network_check;
ALTER TABLE contracts ADD CONSTRAINT contracts_network_check
    CHECK (network IN ('mainnet', 'testnet', 'local'));
ALTER TABLE ingest_cursors DROP CONSTRAINT ingest_cursors_network_check;
ALTER TABLE ingest_cursors ADD CONSTRAINT ingest_cursors_network_check
    CHECK (network IN ('mainnet', 'testnet', 'local'));

-- Current executable per contract. NULL kind means not resolved yet.
ALTER TABLE contracts
    ADD COLUMN executable_kind   TEXT CHECK (executable_kind IN ('wasm', 'stellar_asset', 'external_ref', 'missing')),
    ADD COLUMN wasm_hash         BYTEA CHECK (length(wasm_hash) = 32),
    ADD COLUMN external_owner    TEXT,
    ADD COLUMN external_tag      TEXT,
    ADD COLUMN executable_ledger BIGINT;

-- Every executable a contract has had, in the order observed.
CREATE TABLE contract_executables (
    id             BIGSERIAL   PRIMARY KEY,
    network        TEXT        NOT NULL,
    contract_id    TEXT        NOT NULL,
    ledger         BIGINT      NOT NULL,
    kind           TEXT        NOT NULL,
    wasm_hash      BYTEA,
    external_owner TEXT,
    external_tag   TEXT,
    -- 'rpc': read from current state on registration; 'ledger': seen in ledger metadata.
    source         TEXT        NOT NULL CHECK (source IN ('rpc', 'ledger')),
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX contract_executables_lookup ON contract_executables (network, contract_id, ledger);

-- Contract specs, shared by every contract running the same wasm.
CREATE TABLE wasm_specs (
    wasm_hash  BYTEA       PRIMARY KEY CHECK (length(wasm_hash) = 32),
    -- Concatenated ScSpecEntry XDR, as in the wasm's contractspecv0 section.
    spec_xdr   BYTEA       NOT NULL,
    has_events BOOLEAN     NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE events
    ADD COLUMN fields     JSONB,
    ADD COLUMN spec_event TEXT;
