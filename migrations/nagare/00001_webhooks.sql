-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE subscriptions (
    id                   uuid        NOT NULL,
    tenant_id            uuid        NOT NULL,
    url                  text        NOT NULL CHECK (char_length(url) BETWEEN 1 AND 2048),
    event_types          text[]      NOT NULL CHECK (cardinality(event_types) BETWEEN 1 AND 50),
    description          text        NOT NULL DEFAULT '' CHECK (char_length(description) <= 255),
    status               text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused')),
    version              bigint      NOT NULL DEFAULT 1,
    consecutive_failures bigint      NOT NULL DEFAULT 0,
    blocked_until        timestamptz,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    PRIMARY KEY (id, tenant_id)
);

CREATE TABLE subscription_secrets (
    subscription_id uuid        NOT NULL,
    tenant_id       uuid        NOT NULL,
    version         bigint      NOT NULL,
    ciphertext      text        NOT NULL,
    created_at      timestamptz NOT NULL,
    expires_at      timestamptz,
    PRIMARY KEY (subscription_id, tenant_id, version),
    FOREIGN KEY (subscription_id, tenant_id) REFERENCES subscriptions (id, tenant_id) ON DELETE CASCADE
);

-- One row per event id, whatever the number of subscriptions it goes to: the ingest dedup key.
CREATE TABLE events (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    type        text        NOT NULL,
    source      text        NOT NULL,
    subject     text        NOT NULL DEFAULT '',
    time        timestamptz NOT NULL,
    data        bytea       NOT NULL,
    traceparent text        NOT NULL DEFAULT '',
    received_at timestamptz NOT NULL,
    PRIMARY KEY (id, tenant_id)
);

CREATE INDEX events_received_idx ON events (received_at);

CREATE TABLE deliveries (
    id                   uuid        NOT NULL,
    tenant_id            uuid        NOT NULL,
    subscription_id      uuid        NOT NULL,
    event_id             uuid        NOT NULL,
    event_type           text        NOT NULL,
    event_time           timestamptz NOT NULL,
    status               text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts             bigint      NOT NULL DEFAULT 0,
    next_attempt_at      timestamptz,
    lease_until          timestamptz,
    last_attempt_at      timestamptz,
    last_response_status bigint,
    last_error           text,
    delivered_at         timestamptz,
    expires_at           timestamptz NOT NULL,
    created_at           timestamptz NOT NULL,
    PRIMARY KEY (id, tenant_id),
    CONSTRAINT deliveries_once_key UNIQUE (subscription_id, event_id, tenant_id),
    FOREIGN KEY (subscription_id, tenant_id) REFERENCES subscriptions (id, tenant_id) ON DELETE CASCADE,
    FOREIGN KEY (event_id, tenant_id) REFERENCES events (id, tenant_id),
    CONSTRAINT deliveries_pending_has_next CHECK (status <> 'pending' OR next_attempt_at IS NOT NULL)
);

CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'pending';
CREATE INDEX deliveries_expiry_idx ON deliveries (expires_at) WHERE status = 'pending';
CREATE INDEX deliveries_subscription_idx ON deliveries (subscription_id, id DESC);
CREATE INDEX deliveries_dead_idx ON deliveries (subscription_id, event_time) WHERE status = 'dead';
CREATE INDEX deliveries_event_idx ON deliveries (event_id);
CREATE INDEX deliveries_created_idx ON deliveries (created_at);

CREATE TABLE delivery_attempts (
    delivery_id     uuid        NOT NULL,
    tenant_id       uuid        NOT NULL,
    number          bigint      NOT NULL,
    attempted_at    timestamptz NOT NULL,
    response_status bigint,
    duration_ms     bigint      NOT NULL,
    error           text,
    PRIMARY KEY (delivery_id, tenant_id, number),
    FOREIGN KEY (delivery_id, tenant_id) REFERENCES deliveries (id, tenant_id) ON DELETE CASCADE
);

-- +goose StatementBegin
DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['subscriptions', 'subscription_secrets', 'events', 'deliveries', 'delivery_attempts'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', t);
        EXECUTE format(
            'CREATE POLICY %I ON %I USING (tenant_id = current_setting(''kumi.tenant_id'', true)::uuid) '
            'WITH CHECK (tenant_id = current_setting(''kumi.tenant_id'', true)::uuid)',
            t || '_tenant', t);
    END LOOP;
END
$$;
-- +goose StatementEnd
