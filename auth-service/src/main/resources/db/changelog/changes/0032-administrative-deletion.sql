--liquibase formatted sql
-- changeset taska:0032-administrative-deletion
CREATE TABLE taska.administrative_deletions (
  id uuid PRIMARY KEY,
  actor_id uuid NOT NULL,
  credential_id uuid NOT NULL,
  target_id uuid NOT NULL,
  expected_version bigint NOT NULL CHECK(expected_version>0),
  reason varchar(1000) NOT NULL CHECK(length(btrim(reason))>0),
  idempotency_key uuid NOT NULL,
  request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
  state text NOT NULL CHECK(state IN ('PREPARING','APPLIED','RELEASING','CANCELLED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(actor_id,idempotency_key)
);
CREATE INDEX admin_deletions_recovery ON taska.administrative_deletions(updated_at,id)
 WHERE state IN ('PREPARING','RELEASING');
ALTER TABLE taska.account_deletion_operations
  ALTER COLUMN challenge_id DROP NOT NULL,
  ALTER COLUMN session_id DROP NOT NULL,
  ADD COLUMN administrative_id uuid REFERENCES taska.administrative_deletions(id),
  ADD CONSTRAINT account_deletion_origin CHECK(
    (administrative_id IS NULL AND session_id IS NOT NULL AND challenge_id IS NOT NULL)
    OR (administrative_id=id AND administrative_id IS NOT NULL AND session_id IS NULL AND challenge_id IS NULL
        AND request_hash IS NULL AND credential_hash IS NULL AND access_closed_at IS NOT NULL AND state<>'ACCEPTED')
  );
