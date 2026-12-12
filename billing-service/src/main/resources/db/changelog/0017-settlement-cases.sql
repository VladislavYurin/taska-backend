SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- The original assessment remains immutable and is returned on source replay.
ALTER TABLE taska.payment_settlements DROP CONSTRAINT payment_settlements_tenant_id_financial_fact_id_key;
ALTER TABLE taska.payment_settlements ADD UNIQUE (tenant_id,financial_fact_id,outcome);

CREATE TABLE taska.settlement_cases (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),tenant_id uuid NOT NULL,
 payment_fact_id uuid NOT NULL,source_fact_id uuid NOT NULL,invoice_id uuid,
 kind text NOT NULL CHECK(kind IN ('UNMATCHED','LATE','PARTIAL','OVERPAYMENT','DUPLICATE_PAYMENT',
   'PARTIAL_CHARGEBACK','EXTERNAL_PARTIAL_REFUND','REVIEW')),
 state text NOT NULL CHECK(state IN ('OPEN','WAITING_EVIDENCE','RETURN_REQUIRED','RETURN_IN_PROGRESS','RESOLVED')),
 assigned_to uuid,version bigint NOT NULL DEFAULT 1 CHECK(version>0),
 evidence_id uuid,evidence_hash bytea CHECK(octet_length(evidence_hash)=32),verified_occurrence timestamptz,
 dispute_state text CHECK(dispute_state IN ('NEEDS_REVIEW','LOST','WON')),
 outcome text,created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(tenant_id,id), UNIQUE(tenant_id,source_fact_id), UNIQUE(tenant_id,id,payment_fact_id),
 FOREIGN KEY(tenant_id,payment_fact_id) REFERENCES taska.payment_facts(tenant_id,id),
 FOREIGN KEY(tenant_id,source_fact_id) REFERENCES taska.payment_facts(tenant_id,id),
 FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
 CHECK((state='RESOLVED')=(outcome IS NOT NULL)),
 CHECK((evidence_id IS NULL)=(evidence_hash IS NULL)),
 CHECK((dispute_state IS NOT NULL)=(kind IN ('PARTIAL_CHARGEBACK','EXTERNAL_PARTIAL_REFUND')))
);
CREATE INDEX settlement_queue ON taska.settlement_cases(tenant_id,created_at,id) WHERE state<>'RESOLVED';
CREATE INDEX settlement_disputes ON taska.settlement_cases(tenant_id,invoice_id,payment_fact_id)
 WHERE dispute_state='NEEDS_REVIEW';

CREATE TABLE taska.settlement_case_commands (
 tenant_id uuid NOT NULL, operation_id uuid NOT NULL, case_id uuid NOT NULL, actor_id uuid NOT NULL,
 action text NOT NULL, version bigint NOT NULL, reason_code text, evidence_id uuid,
 evidence_digest bytea CHECK(octet_length(evidence_digest)=32), decision_id uuid,
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),response text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant_id,operation_id), UNIQUE(tenant_id,case_id,version),
 FOREIGN KEY(tenant_id,case_id) REFERENCES taska.settlement_cases(tenant_id,id),
 FOREIGN KEY(tenant_id,decision_id) REFERENCES taska.payment_settlements(tenant_id,id)
);
CREATE TRIGGER immutable_case_command BEFORE UPDATE OR DELETE ON taska.settlement_case_commands
 FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement();

CREATE TABLE taska.refunds (
 id uuid PRIMARY KEY,tenant_id uuid NOT NULL,case_id uuid NOT NULL,payment_fact_id uuid NOT NULL,
 principal_minor bigint NOT NULL CHECK(principal_minor>0),
 offset_minor bigint NOT NULL DEFAULT 0 CHECK(offset_minor BETWEEN 0 AND principal_minor),
 adjustment_fact_id uuid,currency char(3) NOT NULL,
 method text NOT NULL CHECK(method IN ('WIRE','PSP')),
 state text NOT NULL CHECK(state IN ('REQUESTED','APPROVED','REJECTED','SUBMITTED','CONFIRMED')),
 evidence_completed_at timestamptz NOT NULL, evidence_id uuid NOT NULL,
 evidence_digest bytea NOT NULL CHECK(octet_length(evidence_digest)=32),
 decision_due_at timestamptz,send_due_at timestamptz,decision_at timestamptz,submitted_at timestamptz,confirmed_at timestamptz,
 fee_bearer text NOT NULL CHECK(fee_bearer='TASKA'),
 business_calendar_id text,sla_policy_version text,calendar_version text,calendar_hash bytea,tzdb_version text,sla_snapshot_hash bytea,
 submission_reference_hash bytea CHECK(octet_length(submission_reference_hash)=32),
 confirmed_fact_id uuid,
 UNIQUE(tenant_id,case_id),UNIQUE(tenant_id,payment_fact_id),UNIQUE(tenant_id,confirmed_fact_id),
 UNIQUE(submission_reference_hash),
 FOREIGN KEY(tenant_id,case_id,payment_fact_id) REFERENCES taska.settlement_cases(tenant_id,id,payment_fact_id),
 FOREIGN KEY(tenant_id,adjustment_fact_id) REFERENCES taska.payment_facts(tenant_id,id),
 FOREIGN KEY(tenant_id,confirmed_fact_id) REFERENCES taska.payment_facts(tenant_id,id),
 CHECK((state='REQUESTED')=(decision_at IS NULL)),
 CHECK((state IN ('SUBMITTED','CONFIRMED'))=(submitted_at IS NOT NULL)),
 CHECK((submitted_at IS NULL)=(submission_reference_hash IS NULL)),
 CHECK((state='CONFIRMED')=(confirmed_at IS NOT NULL)),
 CHECK((confirmed_at IS NULL)=(confirmed_fact_id IS NULL)),
 CHECK(decision_at>=evidence_completed_at AND submitted_at>=decision_at AND confirmed_at>=submitted_at),
 CHECK(method='PSP' OR (decision_due_at IS NOT NULL AND send_due_at IS NOT NULL AND decision_due_at=send_due_at
    AND decision_due_at>evidence_completed_at AND sla_policy_version IS NOT NULL AND sla_policy_version='WIRE_RETURN_ES_V1'
    AND business_calendar_id IS NOT NULL AND calendar_version IS NOT NULL AND calendar_hash IS NOT NULL AND octet_length(calendar_hash)=32
    AND tzdb_version IS NOT NULL AND sla_snapshot_hash IS NOT NULL AND octet_length(sla_snapshot_hash)=32))
);
CREATE INDEX wire_sla_alert ON taska.refunds(tenant_id,decision_due_at) WHERE method='WIRE';

CREATE FUNCTION taska.guard_refund() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Immutable refund history' USING ERRCODE='23514'; END IF;
 IF TG_OP='INSERT' THEN
  PERFORM 1 FROM taska.payment_facts WHERE tenant_id=NEW.tenant_id AND id=NEW.payment_fact_id
    AND source_method=NEW.method AND currency=NEW.currency FOR UPDATE;
  IF NOT FOUND OR NEW.state<>'REQUESTED' OR NOT EXISTS(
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
       AND f.fact_kind='CHARGEBACK' AND f.allocation_id IS NULL AND b.unallocated_remaining=NEW.principal_minor-NEW.offset_minor)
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
 IF NEW.state='CONFIRMED' AND NOT EXISTS(SELECT 1 FROM taska.payment_facts f WHERE f.tenant_id=NEW.tenant_id
   AND f.id=NEW.confirmed_fact_id AND f.fact_kind='REFUND' AND f.parent_fact_id=NEW.payment_fact_id
   AND f.allocation_id IS NULL AND f.amount_minor=NEW.principal_minor-NEW.offset_minor
   AND sha256(convert_to(f.external_fact_id,'UTF8'))=NEW.submission_reference_hash) THEN
  RAISE EXCEPTION 'Verified outgoing movement required' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER refund_terms BEFORE INSERT OR UPDATE OR DELETE ON taska.refunds
 FOR EACH ROW EXECUTE FUNCTION taska.guard_refund();

-- Run after the ledger's BEFORE triggers have locked the original source.
CREATE FUNCTION taska.respect_reserved_principal() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE r taska.refunds;
BEGIN
 IF TG_TABLE_NAME='payment_facts' THEN
  IF NEW.fact_kind<>'REFUND' OR NEW.allocation_id IS NOT NULL THEN RETURN NEW; END IF;
  SELECT * INTO r FROM taska.refunds WHERE tenant_id=NEW.tenant_id AND payment_fact_id=NEW.root_payment_id
    AND state IN ('REQUESTED','APPROVED','SUBMITTED');
  IF NOT FOUND OR (NEW.fact_kind='REFUND' AND r.state='SUBMITTED' AND NEW.amount_minor=r.principal_minor-r.offset_minor
      AND sha256(convert_to(NEW.external_fact_id,'UTF8'))=r.submission_reference_hash) THEN RETURN NEW; END IF;
 ELSE
  IF NOT EXISTS(SELECT 1 FROM taska.refunds WHERE tenant_id=NEW.tenant_id AND payment_fact_id=NEW.payment_fact_id
    AND state IN ('REQUESTED','APPROVED','SUBMITTED')) THEN RETURN NEW; END IF;
 END IF;
 RAISE EXCEPTION 'Principal reserved for reconciliation' USING ERRCODE='23514';
END $$;
CREATE TRIGGER reserved_payment BEFORE INSERT ON taska.payment_facts FOR EACH ROW EXECUTE FUNCTION taska.respect_reserved_principal();
CREATE TRIGGER reserved_match BEFORE INSERT ON taska.invoice_payment_matches FOR EACH ROW EXECUTE FUNCTION taska.respect_reserved_principal();
CREATE TRIGGER reserved_allocation BEFORE INSERT ON taska.payment_allocations FOR EACH ROW EXECUTE FUNCTION taska.respect_reserved_principal();

-- Every payment can arrive before an invoice assessment. Defer unmatched intake to commit.
CREATE FUNCTION taska.open_unmatched() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,kind,state)
 SELECT NEW.tenant_id,NEW.id,NEW.id,'UNMATCHED','WAITING_EVIDENCE'
 WHERE NOT EXISTS(SELECT 1 FROM taska.payment_settlements WHERE tenant_id=NEW.tenant_id AND financial_fact_id=NEW.id)
 ON CONFLICT(tenant_id,source_fact_id) DO NOTHING;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER unmatched_payment AFTER INSERT ON taska.payment_facts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN(NEW.fact_kind='PAYMENT') EXECUTE FUNCTION taska.open_unmatched();

CREATE VIEW taska.review_intake WITH(security_invoker=true) AS
 SELECT s.tenant_id,s.financial_fact_id AS source_fact_id,s.invoice_id,
  CASE WHEN s.reason_code='PAYMENT_AFTER_DEADLINE' THEN 'LATE'
       WHEN s.reason_code='INVOICE_ALREADY_CLOSED' THEN 'DUPLICATE_PAYMENT'
       WHEN f.amount_minor<i.total_minor THEN 'PARTIAL'
       WHEN f.amount_minor>i.total_minor THEN 'OVERPAYMENT' ELSE 'REVIEW' END AS kind,
  CASE WHEN f.occurred_precision='DAY' THEN 'WAITING_EVIDENCE' ELSE 'OPEN' END AS state
 FROM taska.payment_settlements s JOIN taska.payment_facts f ON f.tenant_id=s.tenant_id AND f.id=s.financial_fact_id
 JOIN taska.invoices i ON i.tenant_id=s.tenant_id AND i.id=s.invoice_id WHERE s.outcome='REVIEW_REQUIRED';
GRANT SELECT ON taska.review_intake TO taska_billing_app;
CREATE FUNCTION taska.intake_assessment() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF NEW.outcome='REVIEW_REQUIRED' THEN
  INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state)
  SELECT tenant_id,source_fact_id,source_fact_id,invoice_id,kind,state FROM taska.review_intake
   WHERE tenant_id=NEW.tenant_id AND source_fact_id=NEW.financial_fact_id
  ON CONFLICT(tenant_id,source_fact_id) DO UPDATE SET invoice_id=excluded.invoice_id,kind=excluded.kind,
   state=excluded.state,version=taska.settlement_cases.version+1,updated_at=now()
   WHERE taska.settlement_cases.kind='UNMATCHED' AND taska.settlement_cases.assigned_to IS NULL;
 ELSIF NEW.reason_code='FULL_TIMELY_VERIFIED' THEN
  UPDATE taska.settlement_cases SET state='RESOLVED',outcome='APPLIED',version=version+1,updated_at=now()
   WHERE tenant_id=NEW.tenant_id AND source_fact_id=NEW.financial_fact_id AND kind='UNMATCHED' AND state<>'RESOLVED';
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER settlement_intake AFTER INSERT ON taska.payment_settlements FOR EACH ROW EXECUTE FUNCTION taska.intake_assessment();

-- Read-only migration policies are removed inside this same transaction. FORCE RLS remains active.
CREATE POLICY intake_history ON taska.payment_settlements FOR SELECT TO taska_billing_migrator USING(true);
CREATE POLICY intake_history ON taska.payment_facts FOR SELECT TO taska_billing_migrator USING(true);
CREATE POLICY intake_history ON taska.invoices FOR SELECT TO taska_billing_migrator USING(true);
CREATE POLICY intake_history ON taska.payment_allocations FOR SELECT TO taska_billing_migrator USING(true);
CREATE POLICY intake_history ON taska.invoice_payment_matches FOR SELECT TO taska_billing_migrator USING(true);
INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state)
 SELECT tenant_id,source_fact_id,source_fact_id,invoice_id,kind,state FROM taska.review_intake;
INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,kind,state)
 SELECT tenant_id,id,id,'UNMATCHED','WAITING_EVIDENCE' FROM taska.financial_balances b WHERE unallocated_remaining>0
 AND NOT EXISTS(SELECT 1 FROM taska.payment_settlements WHERE tenant_id=b.tenant_id AND financial_fact_id=b.id);
INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state,dispute_state)
 SELECT f.tenant_id,f.root_payment_id,f.id,a.invoice_id,
  CASE WHEN f.fact_kind='CHARGEBACK' THEN 'PARTIAL_CHARGEBACK' ELSE 'EXTERNAL_PARTIAL_REFUND' END,
  'WAITING_EVIDENCE','NEEDS_REVIEW'
 FROM taska.payment_facts f JOIN taska.payment_allocations a ON a.tenant_id=f.tenant_id AND a.id=f.allocation_id
 WHERE f.fact_kind IN ('REFUND','CHARGEBACK') AND f.amount_minor<a.amount_minor
  AND f.amount_minor>(SELECT coalesce(sum(v.amount_minor),0) FROM taska.payment_facts v
   WHERE v.tenant_id=f.tenant_id AND v.parent_fact_id=f.id AND v.fact_kind='CHARGEBACK_REVERSAL');
DROP POLICY intake_history ON taska.payment_settlements;
DROP POLICY intake_history ON taska.payment_facts;
DROP POLICY intake_history ON taska.invoices;
DROP POLICY intake_history ON taska.payment_allocations;
DROP POLICY intake_history ON taska.invoice_payment_matches;
ALTER TABLE taska.entitlement_snapshots ADD COLUMN case_dispute_only boolean NOT NULL DEFAULT false;
