--liquibase formatted sql
-- changeset taska:0036-tenant-deletion-otp
ALTER TABLE taska.confirmation_challenges
 ADD COLUMN tenant_key_id text,
 ADD COLUMN tenant_binding_version bigint,
 ADD COLUMN tenant_auth_version bigint,
 ADD COLUMN tenant_receipt_key uuid,
 ADD COLUMN tenant_proof bytea,
 ADD CONSTRAINT tenant_delete_scope CHECK (purpose<>'DELETE_TENANT' OR
   (target_id IS NOT NULL AND target_version>0 AND tenant_key_id IS NOT NULL
    AND tenant_binding_version IS NOT NULL AND tenant_auth_version IS NOT NULL));
CREATE INDEX tenant_close_challenge_due ON taska.confirmation_challenges(enqueue_after)
 WHERE purpose='DELETE_TENANT' AND enqueue_after IS NOT NULL;
