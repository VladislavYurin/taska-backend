--liquibase formatted sql
-- changeset taska:0022-account-deletion splitStatements:false
ALTER TABLE taska.users ADD COLUMN account_deleted_at timestamptz;
ALTER TABLE taska.users ADD CONSTRAINT users_deleted_access_closed CHECK(account_deleted_at IS NULL OR status='BLOCKED');
CREATE FUNCTION taska.protect_account_tombstone() RETURNS trigger LANGUAGE plpgsql
 SET search_path=pg_catalog AS $fn$
BEGIN
 IF OLD.account_deleted_at IS NOT NULL AND
   (NEW.account_deleted_at IS DISTINCT FROM OLD.account_deleted_at OR NEW.status<>'BLOCKED'
    OR NEW.auth_version<OLD.auth_version) THEN
  RAISE EXCEPTION 'Account tombstone is irreversible' USING ERRCODE='23514';
 END IF;
 IF NEW.account_deleted_at IS NOT NULL AND NEW.status<>'BLOCKED' THEN
  RAISE EXCEPTION 'Deleted account access must be closed' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END
$fn$;
CREATE TRIGGER protect_account_tombstone BEFORE UPDATE ON taska.users
 FOR EACH ROW EXECUTE FUNCTION taska.protect_account_tombstone();

CREATE TABLE taska.account_deletion_challenges (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 purpose text NOT NULL DEFAULT 'DELETE_ACCOUNT' CHECK(purpose='DELETE_ACCOUNT'),
 channel text NOT NULL CHECK(channel IN ('EMAIL','TELEGRAM')),
 destination varchar(320) NOT NULL,
 binding_version bigint NOT NULL CHECK(binding_version>=0),
 auth_version bigint NOT NULL,
 contact_version bigint NOT NULL,
 password_version bigint NOT NULL,
 key_id text NOT NULL,
 code_hash text NOT NULL,
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL CHECK(expires_at>created_at),
 used_at timestamptz,
 revoked_at timestamptz
);
CREATE INDEX account_deletion_challenges_user_idx ON taska.account_deletion_challenges(user_id,created_at);
CREATE TABLE taska.account_deletion_start_receipts (
 id uuid PRIMARY KEY,
 key_id text NOT NULL,
 subject_hash text NOT NULL,
 body_hash text NOT NULL,
 challenge_id uuid NOT NULL REFERENCES taska.account_deletion_challenges(id) ON DELETE CASCADE,
 expires_at timestamptz NOT NULL
);
CREATE TABLE taska.account_deletion_rates (
 bucket text PRIMARY KEY,
 window_start timestamptz NOT NULL,
 attempts integer NOT NULL CHECK(attempts>0)
);
CREATE TABLE taska.account_deletion_operations (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE RESTRICT,
 session_id uuid NOT NULL,
 challenge_id uuid NOT NULL UNIQUE,
 state text NOT NULL CHECK(state IN ('ACCEPTED','REVOKING','REMOVING_MEMBERSHIPS','ANONYMIZING','COMPLETED','RETRYABLE_FAILURE','POLICY_HOLD','FAILED')),
 membership_snapshot_version bigint NOT NULL DEFAULT 0 CHECK(membership_snapshot_version>=0),
 steps jsonb NOT NULL DEFAULT '{"admission":"PENDING","access":"PENDING","cleanup":"NOT_STARTED"}'::jsonb,
 retention_policy_version bigint,
 retention_hold_version bigint,
 retention_snapshot jsonb,
 key_id text NOT NULL,
 credential_hash text,
 request_hash text,
 failure_code text,
 created_at timestamptz NOT NULL,
 updated_at timestamptz NOT NULL,
 access_closed_at timestamptz,
 fence_released_at timestamptz,
 proof_expires_at timestamptz NOT NULL
);
CREATE UNIQUE INDEX account_deletion_one_active_idx ON taska.account_deletion_operations(user_id)
 WHERE state IN ('ACCEPTED','REVOKING','REMOVING_MEMBERSHIPS','ANONYMIZING','RETRYABLE_FAILURE','POLICY_HOLD');
CREATE TABLE taska.account_deletion_confirm_receipts (
 id uuid PRIMARY KEY,
 operation_id uuid NOT NULL REFERENCES taska.account_deletion_operations(id) ON DELETE CASCADE,
 expires_at timestamptz NOT NULL
);
CREATE TABLE taska.account_deletion_attempt_receipts (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 key_id text NOT NULL,
 credential_hash text NOT NULL,
 request_hash text NOT NULL,
 failure_code text NOT NULL CHECK(failure_code IN ('VALIDATION_FAILED','CONFIRMATION_EXPIRED')),
 expires_at timestamptz NOT NULL
);
CREATE TABLE taska.account_deletion_outbox (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 secret_ref uuid NOT NULL REFERENCES taska.account_deletion_challenges(id) ON DELETE CASCADE,
 kind text NOT NULL DEFAULT 'DELETE_ACCOUNT' CHECK(kind='DELETE_ACCOUNT'),
 channel text NOT NULL CHECK(channel IN ('EMAIL','TELEGRAM')),
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL,
 next_attempt_at timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz,
 lease_id uuid,
 attempts integer NOT NULL DEFAULT 0,
 delivered_at timestamptz
);
CREATE INDEX account_deletion_outbox_due_idx ON taska.account_deletion_outbox(next_attempt_at) WHERE delivered_at IS NULL;
