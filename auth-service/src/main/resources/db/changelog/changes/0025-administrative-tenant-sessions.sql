--liquibase formatted sql
-- changeset taska:0025-administrative-tenant-sessions
ALTER TABLE taska.tenant_sessions ADD COLUMN administrative boolean NOT NULL DEFAULT false;
ALTER TABLE taska.tenant_sessions DROP CONSTRAINT tenant_sessions_membership_version_check;
ALTER TABLE taska.tenant_sessions ADD CONSTRAINT tenant_sessions_membership_shape
 CHECK((administrative AND membership_version=0) OR (NOT administrative AND membership_version>0));
CREATE TABLE taska.administrative_session_audit (
 id uuid PRIMARY KEY,
 actor_id uuid NOT NULL REFERENCES taska.users(id),
 tenant_id uuid NOT NULL,
 session_id uuid NOT NULL REFERENCES taska.tenant_sessions(id),
 request_key uuid NOT NULL,
 action text NOT NULL,
 result text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
