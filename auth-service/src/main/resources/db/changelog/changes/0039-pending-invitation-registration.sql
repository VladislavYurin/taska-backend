--liquibase formatted sql
-- changeset taska:0039-pending-invitation-registration
CREATE INDEX pending_invitation_registration_user
    ON taska.tenant_invitation_registration_grants(used_user_id)
    WHERE used_user_id IS NOT NULL AND activated_at IS NULL;
