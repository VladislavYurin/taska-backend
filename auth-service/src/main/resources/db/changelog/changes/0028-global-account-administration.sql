--liquibase formatted sql
-- changeset taska:0028-global-account-administration splitStatements:false
ALTER TABLE taska.users ADD COLUMN account_version bigint NOT NULL DEFAULT 1
  CHECK (account_version > 0);
CREATE FUNCTION taska.bump_account_version() RETURNS trigger LANGUAGE plpgsql
 SET search_path=pg_catalog AS $fn$
BEGIN
 IF (NEW.status,NEW.global_role,NEW.account_deleted_at)
    IS DISTINCT FROM (OLD.status,OLD.global_role,OLD.account_deleted_at) THEN
   NEW.account_version := OLD.account_version + 1;
 ELSE
   NEW.account_version := OLD.account_version;
 END IF;
 RETURN NEW;
END
$fn$;
CREATE TRIGGER bump_account_version BEFORE UPDATE ON taska.users
 FOR EACH ROW EXECUTE FUNCTION taska.bump_account_version();

CREATE TABLE taska.global_account_audit (
 id uuid PRIMARY KEY,
 actor_id uuid NOT NULL,
 credential_id uuid NOT NULL,
 target_id uuid NOT NULL,
 action text NOT NULL CHECK(action IN ('BLOCK','UNBLOCK','SET_USER_ROLE','SET_GLOBAL_ADMIN_ROLE')),
 reason varchar(1000) NOT NULL CHECK(length(btrim(reason)) > 0),
 idempotency_key uuid NOT NULL,
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 previous_role varchar(32) NOT NULL,
 previous_status varchar(16) NOT NULL,
 previous_version bigint NOT NULL,
 result_role varchar(32) NOT NULL,
 result_status varchar(16) NOT NULL,
 result_version bigint NOT NULL CHECK(result_version>=previous_version),
 created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(actor_id,idempotency_key)
);
CREATE INDEX global_account_audit_target ON taska.global_account_audit(target_id,created_at,id);
