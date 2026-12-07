--liquibase formatted sql
-- changeset taska:0019-global-password-recovery
-- No password, recovery token, email address or request body is persisted in these queues/receipts.
ALTER TABLE taska.users ADD COLUMN password_version bigint NOT NULL DEFAULT 1 CHECK(password_version>0);

CREATE TABLE taska.password_recovery_tokens (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 purpose text NOT NULL DEFAULT 'ACCOUNT_RECOVERY' CHECK(purpose='ACCOUNT_RECOVERY'),
 auth_version bigint NOT NULL CHECK(auth_version>0),
 contact_version bigint NOT NULL CHECK(contact_version>0),
 key_id text NOT NULL,
 token_hash text NOT NULL UNIQUE,
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL CHECK(expires_at>created_at),
 used_at timestamptz,
 revoked_at timestamptz
);
CREATE INDEX password_recovery_user_idx ON taska.password_recovery_tokens(user_id);
CREATE TABLE taska.password_recovery_receipts (
 id uuid PRIMARY KEY,
 key_id text NOT NULL,
 operation text NOT NULL CHECK(operation IN ('START','COMPLETE')),
 subject_hash text NOT NULL,
 body_hash text NOT NULL,
 expires_at timestamptz NOT NULL
);
CREATE INDEX password_recovery_receipt_expiry_idx ON taska.password_recovery_receipts(expires_at);
CREATE TABLE taska.password_recovery_outbox (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 secret_ref uuid REFERENCES taska.password_recovery_tokens(id) ON DELETE CASCADE,
 kind text NOT NULL CHECK(kind IN ('PRIVATE','PASSWORD_CHANGED')),
 event_json text,
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL,
 next_attempt_at timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz,
 lease_id uuid,
 attempts integer NOT NULL DEFAULT 0,
 delivered_at timestamptz,
 CHECK((kind='PRIVATE' AND secret_ref IS NOT NULL AND event_json IS NULL)
    OR (kind='PASSWORD_CHANGED' AND secret_ref IS NULL AND event_json IS NOT NULL))
);
CREATE INDEX password_recovery_outbox_due_idx ON taska.password_recovery_outbox(next_attempt_at) WHERE delivered_at IS NULL;
