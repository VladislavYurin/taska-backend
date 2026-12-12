--liquibase formatted sql
-- changeset taska:0029-profile-retention splitStatements:false
ALTER TABLE taska.account_deletion_operations
 ADD COLUMN retention_next_at timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN retention_decision_id uuid UNIQUE,
 ADD COLUMN retention_applied_at timestamptz,
 ADD COLUMN retention_confirmed_at timestamptz,
 ADD CHECK(retention_confirmed_at IS NULL OR retention_applied_at IS NOT NULL),
 ADD CHECK(retention_applied_at IS NULL OR (retention_decision_id IS NOT NULL AND access_closed_at IS NOT NULL
    AND retention_snapshot IS NOT NULL AND retention_policy_version>0 AND retention_hold_version>=0));
CREATE INDEX account_retention_due_idx ON taska.account_deletion_operations(retention_next_at,id)
 WHERE access_closed_at IS NOT NULL AND retention_confirmed_at IS NULL;
