--liquibase formatted sql
-- changeset taska:0020-account-email-change
-- Fail closed on ambiguous historical identities; never merge accounts automatically.
CREATE UNIQUE INDEX users_canonical_email_uniq ON taska.users(lower(btrim(email)));
CREATE TABLE taska.email_change_challenges (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 purpose text NOT NULL DEFAULT 'CHANGE_EMAIL' CHECK(purpose='CHANGE_EMAIL'),
 pending_email varchar(320) NOT NULL,
 old_email varchar(320) NOT NULL,
 auth_version bigint NOT NULL,
 contact_version bigint NOT NULL,
 password_version bigint NOT NULL,
 key_id text NOT NULL,
 revision integer NOT NULL DEFAULT 0 CHECK(revision BETWEEN 0 AND 3),
 code_hash text NOT NULL,
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL CHECK(expires_at>created_at),
 sent_at timestamptz NOT NULL,
 used_at timestamptz,
 revoked_at timestamptz
);
CREATE INDEX email_change_user_idx ON taska.email_change_challenges(user_id);
CREATE TABLE taska.email_change_receipts (
 id uuid PRIMARY KEY,
 key_id text NOT NULL,
 operation text NOT NULL,
 subject_hash text NOT NULL,
 body_hash text NOT NULL,
 result_json text NOT NULL,
 expires_at timestamptz NOT NULL
);
CREATE INDEX email_change_receipts_expiry_idx ON taska.email_change_receipts(expires_at);
CREATE TABLE taska.email_change_outbox (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL REFERENCES taska.users(id) ON DELETE CASCADE,
 secret_ref uuid REFERENCES taska.email_change_challenges(id) ON DELETE CASCADE,
 kind text NOT NULL CHECK(kind IN ('CHANGE_EMAIL','EMAIL_CHANGE_SECURITY','EMAIL_CHANGED')),
 revision integer NOT NULL,
 event_json text,
 created_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL,
 next_attempt_at timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz,
 lease_id uuid,
 attempts integer NOT NULL DEFAULT 0,
 delivered_at timestamptz,
 CHECK((kind='EMAIL_CHANGED' AND secret_ref IS NULL AND event_json IS NOT NULL)
    OR (kind<>'EMAIL_CHANGED' AND secret_ref IS NOT NULL AND event_json IS NULL))
);
CREATE INDEX email_change_outbox_due_idx ON taska.email_change_outbox(next_attempt_at) WHERE delivered_at IS NULL;
