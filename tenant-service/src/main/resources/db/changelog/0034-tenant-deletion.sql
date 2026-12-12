SET LOCAL ROLE taska_tenant_migrator;
CREATE TABLE taska.tenant_deletions (
 tenant_id uuid PRIMARY KEY, id uuid NOT NULL UNIQUE,
 actor_id uuid NOT NULL, request_key uuid NOT NULL, challenge_id uuid NOT NULL,
 accepted_version bigint NOT NULL CHECK(accepted_version>0),
 state text NOT NULL DEFAULT 'ACCEPTED' CHECK(state IN ('ACCEPTED','RUNNING','SUCCEEDED','MANUAL_REVIEW')),
 billing_stopped boolean NOT NULL DEFAULT false, pending_finance boolean NOT NULL DEFAULT true,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(tenant_id,id)
);
ALTER TABLE taska.tenant_deletions ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.tenant_deletions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.tenant_deletions
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT INSERT,SELECT,UPDATE(state,billing_stopped,pending_finance,updated_at)
 ON taska.tenant_deletions TO taska_tenant_app;
CREATE TABLE taska.tenant_deletion_dispatch (
 tenant_id uuid PRIMARY KEY, id uuid NOT NULL, due_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(tenant_id,id) REFERENCES taska.tenant_deletions(tenant_id,id)
);
CREATE INDEX tenant_deletion_due ON taska.tenant_deletion_dispatch(due_at,tenant_id);
GRANT INSERT, SELECT, UPDATE(due_at), DELETE ON taska.tenant_deletion_dispatch TO taska_tenant_app;
