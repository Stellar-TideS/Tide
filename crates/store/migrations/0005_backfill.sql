-- First ledger the live ingester committed with the contract in its watch set.
-- Backfill jobs without an explicit end stop just before it.
ALTER TABLE contracts ADD COLUMN live_from BIGINT;

-- 'backfill': seen in ledger metadata by a backfill job; history only, never "current".
ALTER TABLE contract_executables DROP CONSTRAINT contract_executables_source_check;
ALTER TABLE contract_executables ADD CONSTRAINT contract_executables_source_check
    CHECK (source IN ('rpc', 'ledger', 'backfill'));

-- Backfill jobs read one contract's history, newest ledger first.
CREATE TABLE backfill_jobs (
    id               BIGSERIAL PRIMARY KEY,
    network          TEXT NOT NULL CHECK (network IN ('mainnet', 'testnet', 'local')),
    contract_id      TEXT NOT NULL,
    from_ledger      BIGINT NOT NULL CHECK (from_ledger > 0),
    -- NULL: up to the ledger before live ingestion picked the contract up.
    to_ledger        BIGINT CHECK (to_ledger >= from_ledger),
    deliver_webhooks BOOLEAN NOT NULL DEFAULT false,
    status           TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'done', 'failed', 'cancelled')),
    -- Highest ledger still to do; the job is done when it drops below from_ledger.
    next_ledger      BIGINT,
    -- Contract executables in effect at the end of next_ledger.
    exec_state       JSONB,
    ledgers_done     BIGINT NOT NULL DEFAULT 0,
    events_stored    BIGINT NOT NULL DEFAULT 0,
    failures         INT NOT NULL DEFAULT 0,
    error            TEXT,
    retry_at         TIMESTAMPTZ,
    lease_owner      TEXT,
    lease_until      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ
);
CREATE INDEX backfill_jobs_open_idx ON backfill_jobs (id) WHERE status IN ('pending', 'running');
CREATE INDEX backfill_jobs_contract_idx ON backfill_jobs (network, contract_id);
