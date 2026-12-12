SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Only owner-managed copies. Neither records in the immutable ledger nor the legal vault are inputs.
CREATE TABLE taska.billing_retention_archive (
 tenant_id uuid NOT NULL,
 dataset text NOT NULL CHECK(dataset IN ('invoices','invoice_lines','credit_notes','ledger',
    'payment_facts','refund_facts','chargeback_facts','financial_approval_evidence',
    'oss_transaction_records','raw_provider_payload')),
 record_id uuid NOT NULL,
 case_id uuid NOT NULL UNIQUE,
 source_version bigint NOT NULL CHECK(source_version > 0),
 evidence text NOT NULL CHECK(octet_length(evidence) BETWEEN 2 AND 16384),
 signature bytea NOT NULL CHECK(octet_length(signature) = 64),
 sealed_copy bytea,
 copy_hash text NOT NULL CHECK(copy_hash ~ '^[0-9a-f]{64}$'),
 decision_id uuid UNIQUE,
 checkpoint bytea,
 applied_at timestamptz,
 confirmed_at timestamptz,
 PRIMARY KEY(tenant_id,dataset,record_id),
 CHECK ((sealed_copy IS NOT NULL AND octet_length(sealed_copy)>0
            AND encode(sha256(sealed_copy),'hex')=copy_hash
            AND decision_id IS NULL AND checkpoint IS NULL AND applied_at IS NULL AND confirmed_at IS NULL)
    OR (sealed_copy IS NULL AND decision_id IS NOT NULL AND checkpoint IS NOT NULL AND applied_at IS NOT NULL))
);
ALTER TABLE taska.billing_retention_archive ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.billing_retention_archive FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.billing_retention_archive TO taska_billing_job,taska_billing_migrator
 USING (tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK (tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
REVOKE ALL ON taska.billing_retention_archive FROM PUBLIC,taska_billing_admin,
 taska_billing_dispatcher,taska_billing_app,taska_billing_job;
GRANT SELECT(tenant_id,dataset,record_id,case_id,source_version,evidence,signature,copy_hash,
 decision_id,checkpoint,applied_at,confirmed_at),
 UPDATE(sealed_copy,decision_id,checkpoint,applied_at,confirmed_at)
 ON taska.billing_retention_archive TO taska_billing_job;

CREATE FUNCTION taska.guard_archive_checkpoint() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='INSERT' THEN
   IF NEW.sealed_copy IS NULL THEN RAISE EXCEPTION 'Missing source'; END IF;
   RETURN NEW;
 END IF;
 IF (NEW.tenant_id,NEW.dataset,NEW.record_id,NEW.case_id,NEW.copy_hash)
       IS DISTINCT FROM (OLD.tenant_id,OLD.dataset,OLD.record_id,OLD.case_id,OLD.copy_hash)
    OR OLD.confirmed_at IS NOT NULL THEN RAISE EXCEPTION 'Immutable archive reference'; END IF;
 IF OLD.applied_at IS NOT NULL THEN
   IF NEW.confirmed_at IS NULL OR (to_jsonb(NEW)-'confirmed_at') IS DISTINCT FROM (to_jsonb(OLD)-'confirmed_at')
     THEN RAISE EXCEPTION 'Immutable archive checkpoint'; END IF;
 ELSIF NEW.applied_at IS NOT NULL THEN
   IF NEW.confirmed_at IS NOT NULL OR (NEW.source_version,NEW.evidence,NEW.signature)
        IS DISTINCT FROM (OLD.source_version,OLD.evidence,OLD.signature)
     THEN RAISE EXCEPTION 'Stale archive evidence'; END IF;
 ELSE
   IF NEW.source_version <= OLD.source_version
     OR (NEW.evidence::jsonb->>'bookId', NEW.evidence::jsonb->>'fiscalPeriodId')
        IS DISTINCT FROM (OLD.evidence::jsonb->>'bookId', OLD.evidence::jsonb->>'fiscalPeriodId')
     OR (NEW.evidence::jsonb->>'closingRevision')::bigint < (OLD.evidence::jsonb->>'closingRevision')::bigint
     OR ((NEW.evidence::jsonb->>'lastEntryAt',NEW.evidence::jsonb->>'precision',NEW.evidence::jsonb->>'fiscalZone')
           IS DISTINCT FROM (OLD.evidence::jsonb->>'lastEntryAt',OLD.evidence::jsonb->>'precision',OLD.evidence::jsonb->>'fiscalZone')
           AND (NEW.evidence::jsonb->>'closingRevision')::bigint <= (OLD.evidence::jsonb->>'closingRevision')::bigint)
     THEN RAISE EXCEPTION 'Unrelated or stale correction'; END IF;
 END IF;
 RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION taska.guard_archive_checkpoint() FROM PUBLIC;
CREATE TRIGGER billing_retention_guard BEFORE INSERT OR UPDATE ON taska.billing_retention_archive
 FOR EACH ROW EXECUTE FUNCTION taska.guard_archive_checkpoint();
