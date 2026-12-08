-- Plans: quotas and limits. NULL means unlimited.
CREATE TABLE plans (
    id                   TEXT PRIMARY KEY,
    max_contracts        INT CHECK (max_contracts >= 0),
    max_webhooks         INT CHECK (max_webhooks >= 0),
    max_events_per_month BIGINT CHECK (max_events_per_month >= 0),
    -- Requests per second per API process, with this burst.
    rate_limit_per_sec   INT CHECK (rate_limit_per_sec > 0),
    rate_limit_burst     INT CHECK (rate_limit_burst > 0),
    retention_days       INT CHECK (retention_days > 0),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO plans (id) VALUES ('unlimited');

CREATE TABLE tenants (
    id             BIGSERIAL PRIMARY KEY,
    name           TEXT NOT NULL UNIQUE,
    plan_id        TEXT NOT NULL REFERENCES plans (id),
    -- Overrides the plan's retention.
    retention_days INT CHECK (retention_days > 0),
    status         TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- The single tenant of a self-hosted deployment; owns everything created before tenants.
INSERT INTO tenants (id, name, plan_id) VALUES (1, 'default', 'unlimited');
SELECT setval('tenants_id_seq', 1);

-- API keys: `tide_<prefix>_<secret>`; only the SHA-256 of the whole key is stored.
CREATE TABLE api_keys (
    id           BIGSERIAL PRIMARY KEY,
    tenant_id    BIGINT NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    prefix       TEXT NOT NULL UNIQUE,
    key_hash     BYTEA NOT NULL CHECK (length(key_hash) = 32),
    name         TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ,
    revoked_at   TIMESTAMPTZ
);
CREATE INDEX api_keys_tenant_idx ON api_keys (tenant_id);

-- Per-tenant registrations. `contracts` keeps one row per watched contract with the
-- union of its tenants' topic filters.
CREATE TABLE tenant_contracts (
    tenant_id     BIGINT NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    network       TEXT NOT NULL,
    contract_id   TEXT NOT NULL,
    topic_filters JSONB NOT NULL DEFAULT '[]',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, network, contract_id)
);
CREATE INDEX tenant_contracts_contract_idx ON tenant_contracts (network, contract_id);
INSERT INTO tenant_contracts (tenant_id, network, contract_id, topic_filters, created_at)
    SELECT 1, network, contract_id, topic_filters, created_at FROM contracts;

ALTER TABLE webhook_subscriptions ADD COLUMN tenant_id BIGINT NOT NULL DEFAULT 1 REFERENCES tenants (id) ON DELETE CASCADE;
ALTER TABLE webhook_subscriptions ALTER COLUMN tenant_id DROP DEFAULT;
CREATE INDEX webhook_subscriptions_tenant_idx ON webhook_subscriptions (tenant_id);
ALTER TABLE backfill_jobs ADD COLUMN tenant_id BIGINT NOT NULL DEFAULT 1 REFERENCES tenants (id) ON DELETE CASCADE;
ALTER TABLE backfill_jobs ALTER COLUMN tenant_id DROP DEFAULT;
CREATE INDEX backfill_jobs_tenant_idx ON backfill_jobs (tenant_id, id);

-- Usage per tenant and calendar month (UTC), for quotas and billing.
-- Metrics: events_indexed, events_backfilled, webhook_deliveries, api_requests.
CREATE TABLE usage_counters (
    tenant_id  BIGINT NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    period     DATE NOT NULL CHECK (extract(day FROM period) = 1),
    metric     TEXT NOT NULL,
    count      BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, period, metric)
);

-- Retention deletes by contract and age.
CREATE INDEX events_contract_time_idx ON events (network, contract_id, close_time);
