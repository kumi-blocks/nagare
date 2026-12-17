-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- Per tenant read order of the events (ADR 18): the ingest locks the tenant's counter row, so seq follows the
-- commit order and has no gaps.
CREATE TABLE event_counters (
    tenant_id uuid   NOT NULL PRIMARY KEY,
    last_seq  bigint NOT NULL CHECK (last_seq >= 0)
);

ALTER TABLE event_counters ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_counters FORCE ROW LEVEL SECURITY;
CREATE POLICY event_counters_tenant ON event_counters
    USING (tenant_id = current_setting('kumi.tenant_id', true)::uuid)
    WITH CHECK (tenant_id = current_setting('kumi.tenant_id', true)::uuid);

ALTER TABLE events ADD COLUMN seq bigint;

UPDATE events e SET seq = ordered.seq
FROM (
    SELECT id, tenant_id, row_number() OVER (PARTITION BY tenant_id ORDER BY received_at, id) AS seq FROM events
) ordered
WHERE e.id = ordered.id AND e.tenant_id = ordered.tenant_id;

INSERT INTO event_counters (tenant_id, last_seq)
SELECT tenant_id, max(seq) FROM events GROUP BY tenant_id;

-- reason: the table was filled above in the same transaction; there are no clients yet (ADR 18).
-- squawk-ignore adding-not-nullable-field
ALTER TABLE events ALTER COLUMN seq SET NOT NULL;

-- reason: goose runs each file in a transaction and the table is small before the first client (ADR 18).
-- squawk-ignore require-concurrent-index-creation
CREATE UNIQUE INDEX events_seq_key ON events (tenant_id, seq);

-- reason: same as events_seq_key.
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX events_time_idx ON events (tenant_id, time, id);

ALTER TABLE subscriptions
    ADD COLUMN failing_since   timestamptz,
    ADD COLUMN last_failure_at timestamptz,
    ADD COLUMN disabled_at     timestamptz,
    ADD COLUMN disabled_reason text;

-- reason: the new check accepts every value the old one did, plus disabled.
-- squawk-ignore ban-drop-constraint
ALTER TABLE subscriptions DROP CONSTRAINT subscriptions_status_check;

-- reason: subscriptions has one row per endpoint, at most 20 per tenant; the scan holds the lock for milliseconds.
-- squawk-ignore constraint-missing-not-valid
ALTER TABLE subscriptions ADD CONSTRAINT subscriptions_status_check CHECK (status IN ('active', 'paused', 'disabled'));

-- reason: same as subscriptions_status_check.
-- squawk-ignore constraint-missing-not-valid
ALTER TABLE subscriptions ADD CONSTRAINT subscriptions_disabled_check
    CHECK ((status = 'disabled') = (disabled_reason IS NOT NULL AND disabled_at IS NOT NULL)
       AND (disabled_reason IS NULL OR disabled_reason IN ('endpoint_gone', 'failing')));
