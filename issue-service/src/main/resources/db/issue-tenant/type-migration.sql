SET LOCAL ROLE taska_issue_migrator;
SET LOCAL search_path=pg_catalog;

-- Receipt сохраняется после удаления проекта: поздняя доставка не повторяет перенос.
CREATE TABLE taska.type_migration_receipts(
 tenant_id uuid NOT NULL,operation_id uuid NOT NULL,project_id uuid NOT NULL,
 source_code text NOT NULL,source_generation uuid NOT NULL,target_code text,target_generation uuid,
 command_hash text NOT NULL CHECK(command_hash ~ '^[0-9a-f]{64}$'),
 actor_user_id uuid NOT NULL,grant_id uuid,grant_generation bigint,
 actor_auth_version bigint NOT NULL CHECK(actor_auth_version>0),membership_version bigint NOT NULL CHECK(membership_version>0),
 operation_fence bigint NOT NULL CHECK(operation_fence>0),
 state text NOT NULL CHECK(state IN ('APPLIED','CANCELLED')),
 moved_count bigint NOT NULL CHECK(moved_count BETWEEN 0 AND 5000),created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant_id,operation_id),
 UNIQUE(tenant_id,project_id,operation_id),
 CHECK((target_code IS NULL)=(target_generation IS NULL)),
 CHECK((grant_id IS NULL)=(grant_generation IS NULL)),CHECK(grant_generation IS NULL OR grant_generation>0),
 CHECK(state<>'CANCELLED' OR moved_count=0),CHECK(target_code IS NULL OR target_code<>source_code)
);
CREATE INDEX type_migration_project ON taska.type_migration_receipts(tenant_id,project_id,operation_id);

-- Закрытый fence можно заменить только новой операцией; старый release не затрагивает новую.
CREATE TABLE taska.type_migration_fences(
 tenant_id uuid NOT NULL,project_id uuid NOT NULL,issue_type text NOT NULL,
 operation_id uuid NOT NULL,generation uuid NOT NULL,active boolean NOT NULL,
 PRIMARY KEY(tenant_id,project_id,issue_type),
 FOREIGN KEY(tenant_id,project_id,operation_id) REFERENCES taska.type_migration_receipts(tenant_id,project_id,operation_id)
);
CREATE INDEX type_migration_active ON taska.type_migration_fences(tenant_id,project_id,operation_id) WHERE active;

CREATE FUNCTION taska.type_migration_receipt_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 RAISE EXCEPTION 'Type migration receipt is immutable';
END $body$;
CREATE TRIGGER type_migration_receipt_immutable BEFORE UPDATE OR DELETE ON taska.type_migration_receipts
FOR EACH ROW EXECUTE FUNCTION taska.type_migration_receipt_immutable();

CREATE FUNCTION taska.type_migration_fence_identity() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 IF ROW(NEW.tenant_id,NEW.project_id,NEW.issue_type) IS DISTINCT FROM ROW(OLD.tenant_id,OLD.project_id,OLD.issue_type)
    OR (OLD.active AND ROW(NEW.operation_id,NEW.generation) IS DISTINCT FROM ROW(OLD.operation_id,OLD.generation))
    OR (NOT OLD.active AND NEW.active AND NEW.operation_id=OLD.operation_id) THEN
  RAISE EXCEPTION 'Type migration fence identity changed';
 END IF;
 RETURN NEW;
END $body$;
CREATE TRIGGER type_migration_fence_identity BEFORE UPDATE ON taska.type_migration_fences
FOR EACH ROW EXECUTE FUNCTION taska.type_migration_fence_identity();
