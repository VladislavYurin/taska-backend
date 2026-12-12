--liquibase formatted sql
-- changeset taska:0023-tenant-invitation-registration
CREATE TABLE taska.tenant_invitation_registration_grants (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  invitation_id uuid NOT NULL,
  token_version uuid NOT NULL,
  email varchar(254) NOT NULL,
  expires_at timestamptz NOT NULL,
  used_user_id uuid,
  terms_accepted_at timestamptz,
  activated_at timestamptz,
  UNIQUE (tenant_id,invitation_id,token_version),
  CHECK ((used_user_id IS NULL) = (terms_accepted_at IS NULL)),
  CHECK (activated_at IS NULL OR used_user_id IS NOT NULL)
);
