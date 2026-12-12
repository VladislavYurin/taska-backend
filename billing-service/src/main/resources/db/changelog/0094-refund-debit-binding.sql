SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- One refund per (tenant_id, payment_fact_id). Record the pre-debit position under the
-- immutable_financial_fact trigger's parent lock. No transaction timestamps or guessed backfill.
ALTER TABLE taska.payment_facts ADD COLUMN refund_offset_before bigint
  CHECK (refund_offset_before IS NULL OR
         (fact_kind='CHARGEBACK' AND allocation_id IS NULL AND refund_offset_before>=0));

CREATE FUNCTION taska.stamp_refund_debit() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 NEW.refund_offset_before := NULL;
 IF NEW.fact_kind='CHARGEBACK' AND NEW.allocation_id IS NULL THEN
   SELECT r.principal_minor - b.unallocated_remaining INTO NEW.refund_offset_before
    FROM taska.refunds r JOIN taska.financial_balances b ON b.tenant_id=r.tenant_id AND b.id=r.payment_fact_id
    WHERE r.tenant_id=NEW.tenant_id AND r.payment_fact_id=NEW.parent_fact_id
      AND r.state IN ('REQUESTED','APPROVED') AND b.unallocated_remaining<=r.principal_minor;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stamp_refund_debit BEFORE INSERT ON taska.payment_facts
 FOR EACH ROW EXECUTE FUNCTION taska.stamp_refund_debit();

-- Several debits can already be visible. Reconcile one fact at its exact starting position,
-- and keep submission blocked until the ledger and the outstanding principal agree.
CREATE OR REPLACE FUNCTION taska.guard_refund() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Immutable refund history' USING ERRCODE='23514'; END IF;
 IF TG_OP='INSERT' THEN
  PERFORM 1 FROM taska.payment_facts WHERE tenant_id=NEW.tenant_id AND id=NEW.payment_fact_id
    AND source_method=NEW.method AND currency=NEW.currency FOR UPDATE;
  IF NOT FOUND OR NEW.state<>'REQUESTED' OR NEW.offset_minor<>0 OR NEW.adjustment_fact_id IS NOT NULL OR NOT EXISTS(
    SELECT 1 FROM taska.financial_balances WHERE tenant_id=NEW.tenant_id AND id=NEW.payment_fact_id
     AND unallocated_remaining=NEW.principal_minor) THEN
   RAISE EXCEPTION 'Whole remaining source required' USING ERRCODE='23514';
  END IF;
  RETURN NEW;
 END IF;
 -- A verified, external chargeback may preempt an unsent intent. Never initiate a
 -- second payment. Reducing the remaining principal requires an explicit reconciliation.
 IF OLD.state IN ('REQUESTED','APPROVED') AND NEW.offset_minor>OLD.offset_minor
    AND NEW.state=(CASE WHEN NEW.offset_minor=NEW.principal_minor THEN 'REJECTED' ELSE OLD.state END)
    AND (to_jsonb(NEW)-ARRAY['offset_minor','adjustment_fact_id','state','decision_at'])
       IS NOT DISTINCT FROM (to_jsonb(OLD)-ARRAY['offset_minor','adjustment_fact_id','state','decision_at'])
    AND (NEW.decision_at IS NOT DISTINCT FROM OLD.decision_at OR (OLD.decision_at IS NULL AND NEW.state='REJECTED'))
    AND EXISTS(SELECT 1 FROM taska.payment_facts f JOIN taska.financial_balances b ON b.tenant_id=f.tenant_id AND b.id=f.parent_fact_id
      WHERE f.tenant_id=NEW.tenant_id AND f.id=NEW.adjustment_fact_id AND f.parent_fact_id=NEW.payment_fact_id
       AND f.fact_kind='CHARGEBACK' AND f.allocation_id IS NULL AND f.currency=NEW.currency
       AND f.refund_offset_before=OLD.offset_minor AND f.amount_minor=NEW.offset_minor-OLD.offset_minor
       AND b.unallocated_remaining<=NEW.principal_minor-NEW.offset_minor
       AND NOT EXISTS (SELECT 1 FROM taska.payment_facts x WHERE x.tenant_id=f.tenant_id
                       AND x.parent_fact_id=f.id AND x.fact_kind='CHARGEBACK_REVERSAL'))
 THEN RETURN NEW; END IF;
 IF to_jsonb(NEW)-ARRAY['state','decision_at','submitted_at','confirmed_at','submission_reference_hash','confirmed_fact_id']
    IS DISTINCT FROM to_jsonb(OLD)-ARRAY['state','decision_at','submitted_at','confirmed_at','submission_reference_hash','confirmed_fact_id']
    OR (OLD.decision_at IS NOT NULL AND NEW.decision_at IS DISTINCT FROM OLD.decision_at)
    OR (OLD.submitted_at IS NOT NULL AND (NEW.submitted_at,NEW.submission_reference_hash)
         IS DISTINCT FROM (OLD.submitted_at,OLD.submission_reference_hash))
    OR NOT ((OLD.state='REQUESTED' AND NEW.state IN ('APPROVED','REJECTED'))
        OR (OLD.state='APPROVED' AND NEW.state='SUBMITTED') OR (OLD.state='SUBMITTED' AND NEW.state='CONFIRMED')) THEN
  RAISE EXCEPTION 'Immutable refund terms or invalid transition' USING ERRCODE='23514';
 END IF;
 IF NEW.state='SUBMITTED' AND NOT EXISTS(SELECT 1 FROM taska.financial_balances WHERE tenant_id=NEW.tenant_id
   AND id=NEW.payment_fact_id AND unallocated_remaining=NEW.principal_minor-NEW.offset_minor) THEN
  RAISE EXCEPTION 'Unreconciled principal' USING ERRCODE='23514';
 END IF;
 IF NEW.state='CONFIRMED' AND NOT EXISTS(SELECT 1 FROM taska.payment_facts f WHERE f.tenant_id=NEW.tenant_id
   AND f.id=NEW.confirmed_fact_id AND f.fact_kind='REFUND' AND f.parent_fact_id=NEW.payment_fact_id
   AND f.allocation_id IS NULL AND f.amount_minor=NEW.principal_minor-NEW.offset_minor
   AND sha256(convert_to(f.external_fact_id,'UTF8'))=NEW.submission_reference_hash) THEN
  RAISE EXCEPTION 'Verified outgoing movement required' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
