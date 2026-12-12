SET LOCAL ROLE taska_tenant_migrator;
CREATE TABLE taska.tenant_deletion_steps (
  tenant_id uuid NOT NULL, operation_id uuid NOT NULL, domain text NOT NULL,
  completed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,operation_id,domain),
  FOREIGN KEY(tenant_id,operation_id) REFERENCES taska.tenant_deletions(tenant_id,id),
  CHECK(domain IN ('auth-service','project-service','issue-service','workflow-service','notification-service','tenant-service'))
);
ALTER TABLE taska.tenant_deletion_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.tenant_deletion_steps FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.tenant_deletion_steps
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT INSERT,SELECT ON taska.tenant_deletion_steps TO taska_tenant_app;

-- Keep the tenant UUID occupied. Incoming settlement or provisioning messages cannot reopen it.
CREATE FUNCTION taska.protect_tenant_tombstone() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF OLD.lifecycle IN ('DELETING','DELETED') THEN
   IF TG_OP='DELETE' OR NEW.id IS DISTINCT FROM OLD.id OR
      (OLD.lifecycle='DELETED' AND NEW.lifecycle IS DISTINCT FROM OLD.lifecycle) OR
      (OLD.lifecycle='DELETING' AND NEW.lifecycle NOT IN ('DELETING','DELETED')) THEN
     RAISE EXCEPTION 'Terminal tenant state' USING ERRCODE='23514';
   END IF;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER protect_tenant_tombstone BEFORE UPDATE OR DELETE ON taska.tenants
 FOR EACH ROW EXECUTE FUNCTION taska.protect_tenant_tombstone();

GRANT DELETE ON taska.tenant_exports,taska.tenant_invitations TO taska_tenant_app;
