SET LOCAL ROLE taska_workflow_migrator;
SET LOCAL search_path=pg_catalog;
-- Даже release без pin оставляет tombstone против позднего Reserve.
CREATE TABLE taska.type_deletion_workflow_closures(
 tenant_id uuid NOT NULL,operation_id uuid NOT NULL,project_id uuid NOT NULL,
 command_hash text NOT NULL CHECK(command_hash ~ '^[0-9a-f]{64}$'),
 state text NOT NULL CHECK(state IN ('COMPLETED','CANCELLED')),
 created_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(tenant_id,operation_id)
);
CREATE INDEX type_deletion_closure_project ON taska.type_deletion_workflow_closures(tenant_id,project_id,operation_id);
CREATE FUNCTION taska.type_deletion_workflow_closure_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 RAISE EXCEPTION 'Type deletion workflow closure is immutable';
END $body$;
CREATE TRIGGER type_deletion_workflow_closure_immutable BEFORE UPDATE OR DELETE ON taska.type_deletion_workflow_closures
FOR EACH ROW EXECUTE FUNCTION taska.type_deletion_workflow_closure_immutable();
