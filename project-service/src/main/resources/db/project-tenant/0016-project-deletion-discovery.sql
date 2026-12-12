SET LOCAL ROLE taska_project_migrator;

-- Только указатели для планировщика. Доступ к операциям остаётся под FORCE RLS.
CREATE TABLE taska.project_deletion_work (
  tenant_id uuid NOT NULL,
  operation_id uuid NOT NULL,
  PRIMARY KEY (tenant_id, operation_id),
  FOREIGN KEY (tenant_id, operation_id)
    REFERENCES taska.project_deletion_operations(tenant_id, id)
);
REVOKE ALL ON taska.project_deletion_work FROM PUBLIC, taska_project_app,
  taska_project_job, taska_project_admin, taska_project_dispatcher;

CREATE FUNCTION taska.track_project_deletion() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
  IF NEW.state='SUCCEEDED' THEN
    DELETE FROM taska.project_deletion_work WHERE tenant_id=NEW.tenant_id AND operation_id=NEW.id;
  ELSIF TG_OP='INSERT' THEN
    INSERT INTO taska.project_deletion_work VALUES (NEW.tenant_id, NEW.id);
  END IF;
  RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION taska.track_project_deletion() FROM PUBLIC;
CREATE TRIGGER track_project_deletion AFTER INSERT OR UPDATE OF state ON taska.project_deletion_operations
  FOR EACH ROW EXECUTE FUNCTION taska.track_project_deletion();

-- Только внутри этой транзакции. CREATE TRIGGER уже заблокировал конкурентные записи.
CREATE POLICY deletion_work_backfill ON taska.project_deletion_operations
  FOR SELECT TO taska_project_migrator USING (true);
INSERT INTO taska.project_deletion_work(tenant_id, operation_id)
  SELECT tenant_id, id FROM taska.project_deletion_operations WHERE state <> 'SUCCEEDED';
DROP POLICY deletion_work_backfill ON taska.project_deletion_operations;

CREATE FUNCTION taska.project_deletion_tenants(after_tenant uuid) RETURNS SETOF uuid
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
  SELECT DISTINCT tenant_id FROM taska.project_deletion_work
    WHERE after_tenant IS NULL OR tenant_id > after_tenant
    ORDER BY tenant_id LIMIT 100
$$;
REVOKE ALL ON FUNCTION taska.project_deletion_tenants(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION taska.project_deletion_tenants(uuid) TO taska_project_app;

CREATE INDEX project_deletion_pending ON taska.project_deletion_operations(tenant_id,updated_at,id)
  WHERE state <> 'SUCCEEDED';
