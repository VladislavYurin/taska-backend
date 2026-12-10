SET LOCAL ROLE taska_tenant_migrator;

ALTER TABLE taska.tenant_invitations ADD COLUMN last_resend_at timestamptz;
ALTER TABLE taska.tenant_invitations ADD CHECK (last_resend_at >= issued_at AND last_resend_at < expires_at);

ALTER TABLE taska.invitation_private_dispatch
  ADD COLUMN expiry_checked_at timestamptz,
  ADD COLUMN expiry_retry_at timestamptz NOT NULL DEFAULT '-infinity'::timestamptz;
CREATE INDEX invite_dispatch_expiry_due
  ON taska.invitation_private_dispatch(expiry_retry_at,expires_at,event_id)
  WHERE expiry_checked_at IS NULL;
GRANT UPDATE(expiry_checked_at,expiry_retry_at) ON taska.invitation_private_dispatch TO taska_tenant_app;
