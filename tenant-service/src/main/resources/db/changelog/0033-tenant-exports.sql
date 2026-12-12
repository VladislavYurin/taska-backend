SET LOCAL ROLE taska_tenant_migrator;
CREATE TABLE taska.tenant_exports (
 tenant_id uuid NOT NULL, id uuid NOT NULL,
 actor_id uuid NOT NULL, operation_id uuid NOT NULL, membership_version bigint NOT NULL CHECK(membership_version>=0), actor_reference bytea NOT NULL,
 tenant_admin boolean NOT NULL, include_attachments boolean NOT NULL, scope_snapshot uuid[] NOT NULL,
 state text NOT NULL DEFAULT 'QUEUED' CHECK (state IN ('QUEUED','RUNNING','READY','FAILED','EXPIRED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), attempts int NOT NULL DEFAULT 0,
 lease_id uuid, ready_at timestamptz, expires_at timestamptz, size_bytes bigint, checksum bytea, archive bytea,
 PRIMARY KEY (tenant_id,id), UNIQUE (tenant_id,actor_id,operation_id),
 CHECK ((state='RUNNING')=(lease_id IS NOT NULL)),
 CHECK ((state IN ('READY','EXPIRED'))=(ready_at IS NOT NULL AND expires_at IS NOT NULL AND expires_at>ready_at)),
 CHECK ((state='READY')=(archive IS NOT NULL)),
 CHECK (state<>'READY' OR (size_bytes=octet_length(archive) AND octet_length(checksum)=32))
);
ALTER TABLE taska.tenant_exports ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.tenant_exports FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.tenant_exports
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT SELECT, INSERT, UPDATE(state,attempts,lease_id,ready_at,expires_at,size_bytes,checksum,archive)
 ON taska.tenant_exports TO taska_tenant_app;

-- Индекс маршрутизации не содержит ни автора, ни данных, ни ключа скачивания.
CREATE TABLE taska.tenant_export_dispatch (
 tenant_id uuid NOT NULL, id uuid NOT NULL, due_at timestamptz NOT NULL,
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,id) REFERENCES taska.tenant_exports(tenant_id,id) ON DELETE CASCADE
);
CREATE INDEX export_due ON taska.tenant_export_dispatch(due_at,tenant_id,id);
GRANT SELECT,INSERT,DELETE,UPDATE(due_at) ON taska.tenant_export_dispatch TO taska_tenant_app;
DO $$ BEGIN
 IF to_regprocedure('taska.attach_export_dispatch()') IS NOT NULL THEN
   PERFORM taska.attach_export_dispatch();
 END IF;
END $$;
