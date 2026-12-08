-- Webhook subscriptions; one per endpoint and contract.
CREATE TABLE webhook_subscriptions (
    id                   BIGSERIAL PRIMARY KEY,
    network              TEXT NOT NULL CHECK (network IN ('mainnet', 'testnet', 'local')),
    contract_id          TEXT NOT NULL,
    url                  TEXT NOT NULL,
    -- ChaCha20-Poly1305 under the server key; the plaintext is the HMAC key.
    secret_ciphertext    BYTEA NOT NULL,
    secret_nonce         BYTEA NOT NULL,
    topic_filters        JSONB NOT NULL DEFAULT '[]',
    field_filters        JSONB NOT NULL DEFAULT '[]',
    status               TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    consecutive_failures INT NOT NULL DEFAULT 0,
    disabled_reason      TEXT,
    disabled_at          TIMESTAMPTZ,
    -- Head-of-line event is backing off until then.
    retry_at             TIMESTAMPTZ,
    -- Worker currently delivering for this subscription.
    lease_owner          TEXT,
    lease_until          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX webhook_subscriptions_active_idx
    ON webhook_subscriptions (network, contract_id) WHERE status = 'active';

-- One row per subscription and event; delivered in event order per subscription.
CREATE TABLE webhook_outbox (
    subscription_id BIGINT NOT NULL REFERENCES webhook_subscriptions (id) ON DELETE CASCADE,
    ledger          BIGINT NOT NULL,
    tx_index        INT NOT NULL,
    event_index     INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts        INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription_id, ledger, tx_index, event_index)
);
CREATE INDEX webhook_outbox_pending_idx
    ON webhook_outbox (subscription_id, ledger, tx_index, event_index) WHERE status = 'pending';
CREATE INDEX webhook_outbox_dead_idx
    ON webhook_outbox (subscription_id, ledger, tx_index, event_index) WHERE status = 'dead';
CREATE INDEX webhook_outbox_delivered_idx ON webhook_outbox (updated_at) WHERE status = 'delivered';

-- Delivery log: every attempt.
CREATE TABLE webhook_attempts (
    id              BIGSERIAL PRIMARY KEY,
    subscription_id BIGINT NOT NULL REFERENCES webhook_subscriptions (id) ON DELETE CASCADE,
    ledger          BIGINT NOT NULL,
    tx_index        INT NOT NULL,
    event_index     INT NOT NULL,
    attempt         INT NOT NULL,
    attempted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- delivered, retry or dead
    outcome         TEXT NOT NULL,
    status_code     INT,
    error           TEXT,
    duration_ms     INT NOT NULL
);
CREATE INDEX webhook_attempts_sub_idx ON webhook_attempts (subscription_id, id DESC);
CREATE INDEX webhook_attempts_time_idx ON webhook_attempts (attempted_at);
