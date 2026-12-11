ALTER TABLE events ALTER COLUMN payload SET NOT NULL;
ALTER TABLE sessions ADD COLUMN state_hash text
 CHECK (state_hash ~ '^[0-9a-f]{64}$');

CREATE POLICY tenant_scope ON tenants
 USING (id = NULLIF(current_setting('agentcircuit.tenant_id', true), '')::uuid)
 WITH CHECK (id = NULLIF(current_setting('agentcircuit.tenant_id', true), '')::uuid);
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;

DO $$
DECLARE
 table_name text;
BEGIN
 FOREACH table_name IN ARRAY ARRAY[
  'sessions', 'events', 'checkpoints', 'effects', 'jobs', 'approvals',
  'grant_redemptions', 'idempotency_keys', 'session_create_idempotency',
  'budget_reservations'
 ]
 LOOP
  EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', table_name);
  EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', table_name);
  EXECUTE format(
   'CREATE POLICY tenant_scope ON %I USING (tenant_id = NULLIF(current_setting(''agentcircuit.tenant_id'', true), '''')::uuid) WITH CHECK (tenant_id = NULLIF(current_setting(''agentcircuit.tenant_id'', true), '''')::uuid)',
   table_name
  );
 END LOOP;
END $$;
