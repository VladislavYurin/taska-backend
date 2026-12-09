SET LOCAL ROLE taska_tenant_migrator;
CREATE TABLE taska.tenant_invitations (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES taska.tenants(id) ON DELETE RESTRICT,
  email_canonical varchar(320) NOT NULL,
  inviter_id uuid NOT NULL,
  inviter_version bigint NOT NULL CHECK (inviter_version > 0),
  member_role text NOT NULL CHECK (member_role IN ('MEMBER','TENANT_ADMIN')),
  token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
  secret_ref uuid NOT NULL UNIQUE,
  operation_id uuid NOT NULL,
  request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
  reservation_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING','ACCEPTED','REVOKED','EXPIRED')),
  issued_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL CHECK (expires_at > issued_at),
  accepted_by uuid,
  accepted_at timestamptz,
  version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, inviter_id, operation_id),
  FOREIGN KEY (tenant_id,reservation_id) REFERENCES taska.quota_reservations(tenant_id,id) ON DELETE RESTRICT
);
CREATE UNIQUE INDEX tenant_invitation_pending_email ON taska.tenant_invitations(tenant_id,email_canonical) WHERE state='PENDING';
CREATE INDEX tenant_invitation_list ON taska.tenant_invitations(tenant_id,issued_at DESC,id DESC);
CREATE INDEX tenant_invitation_inviter ON taska.tenant_invitations(tenant_id,inviter_id) WHERE state='PENDING';

CREATE TABLE taska.invitation_project_grants (
  tenant_id uuid NOT NULL,
  invitation_id uuid NOT NULL,
  project_id uuid NOT NULL,
  project_role text NOT NULL CHECK (project_role IN ('ADMIN','MEMBER','VIEWER')),
  outcome text CHECK (outcome IN ('APPLIED','SKIPPED')),
  outcome_reason text,
  PRIMARY KEY (tenant_id,invitation_id,project_id),
  FOREIGN KEY (tenant_id,invitation_id) REFERENCES taska.tenant_invitations(tenant_id,id) ON DELETE CASCADE
);

-- Глобальный индекс доставки содержит только маршрутизацию, без адресов и токенов.
CREATE TABLE taska.invitation_private_dispatch (
  event_id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  invitation_id uuid NOT NULL,
  secret_ref uuid NOT NULL,
  expires_at timestamptz NOT NULL,
  next_attempt_at timestamptz NOT NULL,
  enqueued_at timestamptz,
  delivery_finished_at timestamptz,
  sent_at timestamptz,
  CHECK (sent_at IS NULL OR delivery_finished_at IS NOT NULL),
  FOREIGN KEY (tenant_id,invitation_id) REFERENCES taska.tenant_invitations(tenant_id,id) ON DELETE CASCADE
);
CREATE INDEX invite_dispatch_due ON taska.invitation_private_dispatch(next_attempt_at,event_id) WHERE delivery_finished_at IS NULL;
CREATE INDEX invite_dispatch_sent ON taska.invitation_private_dispatch(tenant_id,invitation_id,sent_at DESC) WHERE sent_at IS NOT NULL;
REVOKE ALL ON taska.invitation_private_dispatch FROM PUBLIC,taska_tenant_app;
GRANT SELECT,INSERT ON taska.invitation_private_dispatch TO taska_tenant_app;
GRANT UPDATE(next_attempt_at,enqueued_at,delivery_finished_at,sent_at) ON taska.invitation_private_dispatch TO taska_tenant_app;

INSERT INTO taska.platform_configuration_definitions(key,value_type,default_value,owner,minimum_value,maximum_value)
VALUES ('INVITATION_TTL_SECONDS','DURATION_SECONDS','604800'::jsonb,'tenant-service',60,2592000);
INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,created_at)
VALUES ('INVITATION_TTL_SECONDS',1,'DURATION_SECONDS','604800'::jsonb,now(),now());
