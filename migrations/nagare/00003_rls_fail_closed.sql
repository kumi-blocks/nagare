-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- Fail closed (ADR 07, ADR 21): on a pooled connection that once had a tenant, kumi.tenant_id comes back as '' and the
-- old cast raised an error instead of showing nothing. With NULLIF a transaction without tenant sees and writes nothing.
-- +goose StatementBegin
DO $$
DECLARE
    target record;
    scoped constant text := 'tenant_id = NULLIF(current_setting(''kumi.tenant_id'', true), '''')::uuid';
BEGIN
    FOR target IN
        SELECT p.polname, c.relname
        FROM pg_policy p
        JOIN pg_class c ON c.oid = p.polrelid
        WHERE c.relnamespace = current_schema()::regnamespace
          AND pg_get_expr(p.polqual, p.polrelid) LIKE '%kumi.tenant_id%'
    LOOP
        EXECUTE format('ALTER POLICY %I ON %I USING (%s) WITH CHECK (%s)', target.polname, target.relname, scoped, scoped);
    END LOOP;
END
$$;
-- +goose StatementEnd
