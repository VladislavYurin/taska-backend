--liquibase formatted sql
-- changeset taska:0037-tenant-closure splitStatements:false
CREATE TABLE taska.tenant_closures(
 tenant_id uuid PRIMARY KEY, operation_id uuid NOT NULL UNIQUE,
 closed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- The membership lookup runs outside the auth transaction. Serialize stale issuances
-- with the revocation transaction, including personal tokens and administrative sessions.
CREATE FUNCTION taska.fence_tenant_credentials() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_TABLE_NAME='tenant_closures' AND TG_OP<>'INSERT' THEN
   RAISE EXCEPTION 'Immutable closure receipt' USING ERRCODE='23514';
 END IF;
 IF NEW.tenant_id IS NULL THEN RETURN NEW; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended(NEW.tenant_id::text,0));
 IF TG_TABLE_NAME<>'tenant_closures' AND EXISTS (
   SELECT FROM taska.tenant_closures WHERE tenant_id=NEW.tenant_id
 ) THEN
   RAISE EXCEPTION 'Closed tenant' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER closure_guard BEFORE INSERT OR UPDATE OR DELETE ON taska.tenant_closures
 FOR EACH ROW EXECUTE FUNCTION taska.fence_tenant_credentials();
CREATE TRIGGER closed_tenant BEFORE INSERT OR UPDATE OF revoked_at,tenant_id ON taska.tenant_sessions
 FOR EACH ROW WHEN (NEW.revoked_at IS NULL) EXECUTE FUNCTION taska.fence_tenant_credentials();
CREATE TRIGGER closed_tenant BEFORE INSERT OR UPDATE OF revoked_at,tenant_id ON taska.integration_grants
 FOR EACH ROW WHEN (NEW.revoked_at IS NULL) EXECUTE FUNCTION taska.fence_tenant_credentials();
