SET LOCAL ROLE taska_tenant_migrator;

ALTER TABLE taska.tenant_invitations
  ADD COLUMN administrative_inviter boolean NOT NULL DEFAULT false;

COMMENT ON COLUMN taska.tenant_invitations.inviter_version IS
  'Membership generation for regular issuers, account generation for administrative issuers';
