-- Поколение grant сохраняется без выдуманного backfill для прежних операций.
SET LOCAL ROLE taska_project_migrator;
SET LOCAL search_path=pg_catalog;
ALTER TABLE taska.project_type_operations ADD COLUMN grant_generation bigint CHECK(grant_generation>0);
ALTER TABLE taska.issue_type_creations ADD COLUMN binding_released boolean NOT NULL DEFAULT false;
CREATE FUNCTION taska.type_operation_grant_generation_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 IF NEW.grant_generation IS DISTINCT FROM OLD.grant_generation THEN
  RAISE EXCEPTION 'Type operation grant generation is immutable';
 END IF;
 RETURN NEW;
END $body$;
CREATE TRIGGER type_operation_grant_generation_immutable BEFORE UPDATE ON taska.project_type_operations
FOR EACH ROW EXECUTE FUNCTION taska.type_operation_grant_generation_immutable();

-- Gate закрывается один раз; его идентичность и поколение нельзя переиспользовать.
CREATE FUNCTION taska.type_operation_identity_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 IF ROW(NEW.tenant_id,NEW.id,NEW.project_id,NEW.kind,NEW.operation_fence) IS DISTINCT FROM
    ROW(OLD.tenant_id,OLD.id,OLD.project_id,OLD.kind,OLD.operation_fence) OR (NOT OLD.active AND NEW.active) THEN
  RAISE EXCEPTION 'Type operation identity is immutable';
 END IF;
 RETURN NEW;
END $body$;
CREATE TRIGGER type_operation_identity_immutable BEFORE UPDATE ON taska.project_type_operations
FOR EACH ROW EXECUTE FUNCTION taska.type_operation_identity_immutable();

-- Завершённый intent сохраняет команду, результат и однонаправленный признак cleanup.
CREATE FUNCTION taska.type_creation_identity_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 IF ROW(NEW.tenant_id,NEW.id,NEW.project_id,NEW.actor_user_id,NEW.request_id,NEW.node_id,
        NEW.command_hash,NEW.code,NEW.generation,NEW.name,NEW.color,NEW.icon,NEW.shape,NEW.sort_order,
        NEW.desired_workflow_id,NEW.first_type_code,NEW.first_type_generation,NEW.channel,NEW.token_id)
    IS DISTINCT FROM
    ROW(OLD.tenant_id,OLD.id,OLD.project_id,OLD.actor_user_id,OLD.request_id,OLD.node_id,
        OLD.command_hash,OLD.code,OLD.generation,OLD.name,OLD.color,OLD.icon,OLD.shape,OLD.sort_order,
        OLD.desired_workflow_id,OLD.first_type_code,OLD.first_type_generation,OLD.channel,OLD.token_id)
    OR (OLD.binding_released AND NOT NEW.binding_released)
    OR (NEW.binding_released AND NEW.state NOT IN ('COMPLETED','CANCELLED'))
    OR (OLD.state IN ('COMPLETED','CANCELLED') AND
        ROW(NEW.state,NEW.resolved_workflow_id,NEW.error_status,NEW.error_message,NEW.error_details)
        IS DISTINCT FROM ROW(OLD.state,OLD.resolved_workflow_id,OLD.error_status,OLD.error_message,OLD.error_details))
    OR (OLD.state='CANCELLING' AND NEW.state='PENDING') THEN
  RAISE EXCEPTION 'Type creation command and terminal result are immutable';
 END IF;
 RETURN NEW;
END $body$;
CREATE TRIGGER type_creation_identity_immutable BEFORE UPDATE ON taska.issue_type_creations
FOR EACH ROW EXECUTE FUNCTION taska.type_creation_identity_immutable();

CREATE FUNCTION taska.type_deletion_identity_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
 IF ROW(NEW.tenant_id,NEW.id,NEW.project_id,NEW.actor_user_id,NEW.request_id,NEW.node_id,
        NEW.source_code,NEW.source_generation,NEW.target_code,NEW.target_generation,NEW.status_mappings,
        NEW.channel,NEW.token_id,NEW.operation_fence)
    IS DISTINCT FROM
    ROW(OLD.tenant_id,OLD.id,OLD.project_id,OLD.actor_user_id,OLD.request_id,OLD.node_id,
        OLD.source_code,OLD.source_generation,OLD.target_code,OLD.target_generation,OLD.status_mappings,
        OLD.channel,OLD.token_id,OLD.operation_fence)
    OR (OLD.reservation_released AND NOT NEW.reservation_released)
    OR (NEW.reservation_released AND NEW.state NOT IN ('COMPLETED','CANCELLED'))
    OR (OLD.state IN ('COMPLETED','CANCELLED') AND
        ROW(NEW.state,NEW.error_status,NEW.error_message,NEW.error_details)
        IS DISTINCT FROM ROW(OLD.state,OLD.error_status,OLD.error_message,OLD.error_details))
    OR (OLD.state='CANCELLING' AND NEW.state='PENDING') THEN
  RAISE EXCEPTION 'Type deletion command and terminal result are immutable';
 END IF;
 RETURN NEW;
END $body$;
CREATE TRIGGER type_deletion_identity_immutable BEFORE UPDATE ON taska.issue_type_deletions
FOR EACH ROW EXECUTE FUNCTION taska.type_deletion_identity_immutable();
CREATE INDEX type_deletion_actor_request ON taska.issue_type_deletions(tenant_id,project_id,actor_user_id,request_id);
