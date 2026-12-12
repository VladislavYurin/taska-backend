SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;

-- Tenant administrator projection. Never persist addresses, private reasons, commands or tokens.
CREATE TABLE taska.tenant_activity (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 -- History must not prevent tenant erasure. Reads always join the current tenant.
 tenant_id uuid NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 actor_id uuid NOT NULL, administrative boolean NOT NULL,
 kind text NOT NULL CHECK(kind IN (
  'TENANT_CREATED','TENANT_RENAMED','TENANT_PAUSED','TENANT_RESUMED','TENANT_BLOCKED','TENANT_UNBLOCKED',
  'OWNERSHIP_TRANSFERRED','INVITATION_CREATED','INVITATION_RESENT','INVITATION_REVOKED','INVITATION_ACCEPTED',
  'ROLE_CHANGED','MEMBER_SUSPENDED','MEMBER_REACTIVATED','MEMBER_REMOVED','MEMBER_LEFT')),
 target_id uuid NOT NULL,
 CHECK (kind NOT LIKE 'TENANT_%' OR target_id=tenant_id)
);
CREATE INDEX tenant_activity_page ON taska.tenant_activity(tenant_id,created_at DESC,id DESC);
CREATE INDEX tenant_activity_author ON taska.tenant_activity(tenant_id,actor_id,created_at DESC,id DESC);
CREATE INDEX tenant_activity_kind ON taska.tenant_activity(tenant_id,kind,created_at DESC,id DESC);

-- Only actual transitions reach this trigger. Idempotent replies do not insert an audit row.
CREATE FUNCTION taska.append_tenant_activity() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_TABLE_NAME='tenants' THEN
   INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id)
     VALUES(NEW.id,NEW.creation_actor_id,false,'TENANT_CREATED',NEW.id);
 ELSIF TG_TABLE_NAME='tenant_rename_audit' THEN
   INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id)
     VALUES(NEW.tenant_id,NEW.actor_id,NEW.administrative,'TENANT_RENAMED',NEW.tenant_id);
 ELSIF TG_TABLE_NAME='tenant_ownership_audit' THEN
   INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id)
     VALUES(NEW.tenant_id,NEW.actor_id,NEW.administrative,'OWNERSHIP_TRANSFERRED',NEW.new_owner_id);
 ELSIF TG_TABLE_NAME='tenant_invitations' THEN
   INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id)
     VALUES(NEW.tenant_id,NEW.accepted_by,false,'INVITATION_ACCEPTED',NEW.id);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER tenant_activity_created AFTER INSERT ON taska.tenants
 FOR EACH ROW WHEN(NEW.lifecycle='ACTIVE') EXECUTE FUNCTION taska.append_tenant_activity();
CREATE TRIGGER tenant_activity_activated AFTER UPDATE OF lifecycle ON taska.tenants
 FOR EACH ROW WHEN(NEW.lifecycle='ACTIVE' AND OLD.lifecycle IN ('PROVISIONING','AWAITING_PAYMENT'))
 EXECUTE FUNCTION taska.append_tenant_activity();
CREATE TRIGGER tenant_activity_rename AFTER INSERT ON taska.tenant_rename_audit
 FOR EACH ROW WHEN(NEW.result='SUCCEEDED') EXECUTE FUNCTION taska.append_tenant_activity();
CREATE TRIGGER tenant_activity_ownership AFTER INSERT ON taska.tenant_ownership_audit
 FOR EACH ROW EXECUTE FUNCTION taska.append_tenant_activity();
CREATE TRIGGER tenant_activity_accept AFTER UPDATE OF state ON taska.tenant_invitations
 FOR EACH ROW WHEN(OLD.state='PENDING' AND NEW.state='ACCEPTED') EXECUTE FUNCTION taska.append_tenant_activity();

-- Runtime roles cannot mutate, delete or truncate history, including after a role change.
REVOKE ALL ON taska.tenant_activity FROM PUBLIC;
