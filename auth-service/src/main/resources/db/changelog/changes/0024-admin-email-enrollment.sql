--liquibase formatted sql
-- changeset taska:0024-admin-email-enrollment
ALTER TABLE taska.email_change_challenges DROP CONSTRAINT email_change_challenges_purpose_check;
ALTER TABLE taska.email_change_challenges ADD CHECK(purpose IN ('CHANGE_EMAIL','ADMIN_EMAIL_ENROLLMENT'));
ALTER TABLE taska.email_change_outbox DROP CONSTRAINT email_change_outbox_kind_check;
ALTER TABLE taska.email_change_outbox ADD CHECK(kind IN ('CHANGE_EMAIL','ADMIN_EMAIL_ENROLLMENT','EMAIL_CHANGE_SECURITY','EMAIL_CHANGED'));
CREATE TABLE taska.admin_email_audit (
 id uuid PRIMARY KEY,
 target_id uuid NOT NULL REFERENCES taska.users(id),
 challenge_id uuid NOT NULL,
 initiator text NOT NULL,
 reason varchar(512) NOT NULL,
 operation text NOT NULL CHECK(operation IN ('START','CONFIRM')),
 result text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX admin_email_audit_challenge_idx ON taska.admin_email_audit(challenge_id,operation);
