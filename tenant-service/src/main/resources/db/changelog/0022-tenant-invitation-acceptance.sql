SET LOCAL ROLE taska_tenant_migrator;

ALTER TABLE taska.tenant_invitations
  ADD COLUMN acceptance_operation_id uuid,
  ADD COLUMN acceptance_registration_id uuid,
  ADD COLUMN accepted_membership_version bigint CHECK (accepted_membership_version > 0),
  ADD CONSTRAINT accepted_invitation_receipt CHECK (
    state <> 'ACCEPTED'
      OR (accepted_by IS NOT NULL AND accepted_at IS NOT NULL
          AND acceptance_operation_id IS NOT NULL AND accepted_membership_version IS NOT NULL)
  );

CREATE UNIQUE INDEX tenant_invitation_accept_key
  ON taska.tenant_invitations(tenant_id,accepted_by,acceptance_operation_id)
  WHERE state='ACCEPTED';

ALTER TABLE taska.invitation_project_grants ADD COLUMN granted_project_name varchar(240);
