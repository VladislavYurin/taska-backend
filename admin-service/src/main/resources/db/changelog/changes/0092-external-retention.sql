--liquibase formatted sql

--changeset taska:0092-external-retention splitStatements:false
-- Opaque references only. The dedicated provider retains ownership of content and legal evidence.
CREATE TABLE taska.external_retention_inventory (
  record_id uuid PRIMARY KEY, subject_id uuid NOT NULL, provider_id uuid NOT NULL,
  owner_service text NOT NULL, object_id uuid NOT NULL, source_version bigint NOT NULL CHECK (source_version>0),
  dataset text NOT NULL, anchor_at timestamptz NOT NULL CHECK(isfinite(anchor_at)),
  copied_from uuid REFERENCES taska.external_retention_inventory(record_id),
  review text NOT NULL CHECK (review IN ('BACKUP','NO_PERSONAL_EVIDENCE','BLOCKED_LEGAL')),
  legal_decision uuid,
  UNIQUE(provider_id, object_id, source_version),
  CHECK ((review='BLOCKED_LEGAL') = (legal_decision IS NOT NULL)),
  CHECK ((dataset='backup_copies') = (copied_from IS NOT NULL)),
  CHECK (record_id IS DISTINCT FROM copied_from),
  CHECK ((owner_service='platform-operations' AND review='BACKUP'
          AND dataset IN ('database_backups','object_backups','backup_copies'))
    OR (owner_service='observability' AND review<>'BACKUP' AND dataset='general_technical_logs')
    OR (owner_service='security-operations' AND review<>'BACKUP' AND dataset='operational_security_logs'))
);
CREATE TABLE taska.external_retention_work (
  record_id uuid PRIMARY KEY REFERENCES taska.external_retention_inventory(record_id),
  next_at timestamptz NOT NULL, decision_id uuid UNIQUE,
  policy_version bigint, hold_version bigint, effect_at timestamptz, confirmed_at timestamptz,
  CHECK ((decision_id IS NULL AND policy_version IS NULL AND hold_version IS NULL)
    OR (decision_id IS NOT NULL AND policy_version IS NOT NULL AND policy_version>0
       AND hold_version IS NOT NULL AND hold_version>=0)),
  CHECK (effect_at IS NULL OR decision_id IS NOT NULL),
  CHECK (confirmed_at IS NULL OR effect_at IS NOT NULL)
);
CREATE INDEX external_retention_due ON taska.external_retention_work(next_at) WHERE confirmed_at IS NULL;

CREATE FUNCTION taska.register_external_retention() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Immutable retention inventory'; END IF;
 IF NEW.copied_from IS NOT NULL AND NOT EXISTS (
   SELECT 1 FROM taska.external_retention_inventory AS source
   WHERE source.record_id=NEW.copied_from AND source.review='BACKUP'
     AND source.subject_id=NEW.subject_id AND source.anchor_at=NEW.anchor_at
 ) THEN RAISE EXCEPTION 'Missing backup lineage'; END IF;
 INSERT INTO taska.external_retention_work(record_id,next_at)
   VALUES (NEW.record_id, NEW.anchor_at + CASE NEW.owner_service
     WHEN 'platform-operations' THEN interval '840 hours'
     WHEN 'observability' THEN interval '720 hours' ELSE interval '2160 hours' END);
 RETURN NEW;
END $$;
CREATE TRIGGER external_retention_origin AFTER INSERT OR UPDATE OR DELETE
 ON taska.external_retention_inventory FOR EACH ROW EXECUTE FUNCTION taska.register_external_retention();
REVOKE ALL ON taska.external_retention_inventory,taska.external_retention_work FROM PUBLIC;
