SET LOCAL ROLE taska_workflow_migrator;
CREATE TABLE taska.tenant_cleanup_receipts (
  tenant_id uuid PRIMARY KEY, operation_id uuid NOT NULL UNIQUE, closed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE taska.tenant_cleanup_receipts ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.tenant_cleanup_receipts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.tenant_cleanup_receipts
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT INSERT,SELECT ON taska.tenant_cleanup_receipts TO taska_workflow_app;
CREATE FUNCTION taska.fence_closed_tenant() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_TABLE_NAME='tenant_cleanup_receipts' AND TG_OP<>'INSERT' THEN
   RAISE EXCEPTION 'Immutable closure receipt' USING ERRCODE='23514';
 END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended(NEW.tenant_id::text,474));
 IF TG_TABLE_NAME<>'tenant_cleanup_receipts' AND EXISTS(
      SELECT FROM taska.tenant_cleanup_receipts r WHERE r.tenant_id=NEW.tenant_id) THEN
    RAISE EXCEPTION 'Closed tenant' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER closed_receipt BEFORE INSERT OR UPDATE OR DELETE ON taska.tenant_cleanup_receipts
 FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.workflows FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.tenant_workflow_templates FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();
CREATE TRIGGER closed_tenant BEFORE INSERT ON taska.workflow_template_instances FOR EACH ROW EXECUTE FUNCTION taska.fence_closed_tenant();

-- Retain the project cancellation exception. Only confirmed closure may discard a tenant copy.
CREATE OR REPLACE FUNCTION taska.project_instance_cancel() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' AND (EXISTS(SELECT FROM taska.tenant_cleanup_receipts r WHERE r.tenant_id=OLD.tenant_id)
    OR EXISTS(SELECT FROM taska.project_initializations p WHERE p.tenant_id=OLD.tenant_id
       AND p.project_id=OLD.project_id AND p.workflow_id=OLD.workflow_id AND p.state='CANCELLED')) THEN RETURN OLD; END IF;
 RAISE EXCEPTION 'Immutable workflow instantiation receipt' USING ERRCODE='23514';
END $$;
CREATE FUNCTION taska.guard_template_copy() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' AND EXISTS(SELECT FROM taska.tenant_cleanup_receipts r WHERE r.tenant_id=OLD.tenant_id) THEN RETURN OLD; END IF;
 RAISE EXCEPTION 'Immutable tenant template' USING ERRCODE='23514';
END $$;
DROP TRIGGER immutable_copy ON taska.tenant_workflow_templates;
CREATE TRIGGER immutable_copy BEFORE UPDATE OR DELETE ON taska.tenant_workflow_templates FOR EACH ROW EXECUTE FUNCTION taska.guard_template_copy();
GRANT DELETE ON taska.workflow_template_instances, taska.tenant_workflow_templates TO taska_workflow_app;
