-- Topic filters per registration (RPC getEvents semantics); empty means all events.
ALTER TABLE contracts ADD COLUMN topic_filters JSONB NOT NULL DEFAULT '[]';
ALTER TABLE contracts ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- Event-name queries across contracts.
CREATE INDEX events_name_idx ON events (network, name, ledger, tx_index, event_index);
