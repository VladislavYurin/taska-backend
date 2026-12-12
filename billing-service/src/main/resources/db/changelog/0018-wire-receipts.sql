SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Only the immutable invoice owner is used for routing. Access to the actual invoice
-- always requires fresh selected authority and remains subject to tenant FORCE RLS.
CREATE TABLE taska.wire_invoice_routes(
 invoice_id uuid PRIMARY KEY,company_id uuid NOT NULL,
 FOREIGN KEY(company_id,invoice_id) REFERENCES taska.invoices(tenant_id,id)
);
CREATE FUNCTION taska.route_wire_invoice() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 INSERT INTO taska.wire_invoice_routes(invoice_id,company_id) VALUES(NEW.id,NEW.tenant_id);
 RETURN NULL;
END $$;
CREATE TRIGGER wire_invoice_route AFTER INSERT ON taska.invoices
 FOR EACH ROW EXECUTE FUNCTION taska.route_wire_invoice();
CREATE POLICY populate_wire_route ON taska.invoices FOR SELECT TO taska_billing_migrator USING(true);
INSERT INTO taska.wire_invoice_routes(invoice_id,company_id) SELECT id,tenant_id FROM taska.invoices;
DROP POLICY populate_wire_route ON taska.invoices;

-- Platform financial register. A receipt can predate identification of a company.
-- Never store bank credentials, statement text or raw bank documents here.
CREATE TABLE taska.wire_receipt_entries(
 id uuid PRIMARY KEY,bank_reference varchar(200) NOT NULL,account_ref varchar(200) NOT NULL,
 environment text NOT NULL CHECK(environment IN ('LIVE','SANDBOX')),
 amount_minor bigint NOT NULL CHECK(amount_minor>0),payer_ref varchar(200) NOT NULL,
 invoice_id uuid REFERENCES taska.wire_invoice_routes(invoice_id),
 occurred_precision text NOT NULL CHECK(occurred_precision IN ('EXACT','DAY')),
 occurred_at timestamptz,occurred_not_before timestamptz,occurred_before timestamptz,
 evidence_ref varchar(300) NOT NULL,evidence_hash bytea NOT NULL CHECK(octet_length(evidence_hash)=32),
 actor_id uuid NOT NULL,observed_at timestamptz NOT NULL,
 UNIQUE(environment,account_ref,bank_reference),
 CHECK((occurred_precision='EXACT' AND occurred_at IS NOT NULL AND occurred_not_before IS NULL AND occurred_before IS NULL)
 OR (occurred_precision='DAY' AND occurred_at IS NULL AND occurred_before IS NOT NULL
     AND occurred_not_before IS NOT NULL AND occurred_before>occurred_not_before))
);
CREATE INDEX wire_unassigned ON taska.wire_receipt_entries(id) WHERE invoice_id IS NULL;

CREATE TABLE taska.wire_receipt_commands(
 actor_id uuid NOT NULL,action varchar(80) NOT NULL,key varchar(128) NOT NULL,
 payment_id uuid NOT NULL REFERENCES taska.wire_receipt_entries(id),
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 response text NOT NULL,recorded_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(actor_id,action,key)
);
CREATE TABLE taska.wire_evidence_refinements(
 id uuid PRIMARY KEY,payment_id uuid NOT NULL REFERENCES taska.wire_receipt_entries(id),
 evidence_ref varchar(300) NOT NULL,digest bytea NOT NULL CHECK(octet_length(digest)=32),
 payer_ref varchar(200) NOT NULL,occurred_at timestamptz NOT NULL,
 verified_by uuid NOT NULL,verified_at timestamptz NOT NULL,
 UNIQUE(payment_id,digest), UNIQUE(payment_id,id)
);
CREATE TABLE taska.wire_confirmations(
 payment_id uuid PRIMARY KEY REFERENCES taska.wire_receipt_entries(id),
 invoice_id uuid NOT NULL REFERENCES taska.wire_invoice_routes(invoice_id),
 evidence_id uuid,evidence_ref varchar(300) NOT NULL,
 occurred_at timestamptz NOT NULL,confirmed_by uuid NOT NULL,confirmed_at timestamptz NOT NULL,
 FOREIGN KEY(payment_id,evidence_id) REFERENCES taska.wire_evidence_refinements(payment_id,id),
 CHECK(occurred_at<=confirmed_at)
);
CREATE INDEX wire_candidates ON taska.wire_confirmations(invoice_id,payment_id);
CREATE TABLE taska.wire_assessments(
 payment_id uuid PRIMARY KEY REFERENCES taska.wire_confirmations(payment_id),
 decision_id uuid NOT NULL REFERENCES taska.payment_settlements(id),
 allocated_minor bigint NOT NULL CHECK(allocated_minor>0)
);
CREATE INDEX wire_assessment_sources ON taska.wire_assessments(decision_id,payment_id);

-- Keep a minimal global projection for an authorized paginated read. The amounts come
-- from the tenant ledger via invoker-rights triggers, including later confirmed returns.
CREATE TABLE taska.wire_balances(
 payment_id uuid PRIMARY KEY REFERENCES taska.wire_receipt_entries(id),
 unallocated_minor bigint NOT NULL CHECK(unallocated_minor>=0),
 matched_minor bigint NOT NULL CHECK(matched_minor BETWEEN 0 AND unallocated_minor)
);
CREATE FUNCTION taska.refresh_wire_balance() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE payment uuid;
BEGIN
 IF TG_TABLE_NAME='payment_facts' THEN payment:=NEW.root_payment_id; ELSE payment:=NEW.payment_fact_id; END IF;
 UPDATE taska.wire_balances w SET unallocated_minor=b.unallocated_remaining,matched_minor=b.matched_unallocated
  FROM taska.financial_balances b WHERE w.payment_id=payment AND b.tenant_id=NEW.tenant_id AND b.id=payment;
 RETURN NULL;
END $$;
CREATE TRIGGER wire_balance_debit AFTER INSERT ON taska.payment_facts FOR EACH ROW
 WHEN(NEW.source_method='WIRE' AND NEW.fact_kind<>'PAYMENT') EXECUTE FUNCTION taska.refresh_wire_balance();
CREATE TRIGGER wire_balance_match AFTER INSERT ON taska.invoice_payment_matches
 FOR EACH ROW EXECUTE FUNCTION taska.refresh_wire_balance();
CREATE TRIGGER wire_balance_allocation AFTER INSERT ON taska.payment_allocations
 FOR EACH ROW EXECUTE FUNCTION taska.refresh_wire_balance();
GRANT SELECT,INSERT,UPDATE ON taska.wire_balances TO taska_billing_app;
DO $$
DECLARE rel text;
BEGIN
 FOREACH rel IN ARRAY ARRAY['wire_invoice_routes','wire_receipt_entries','wire_receipt_commands',
    'wire_evidence_refinements','wire_confirmations','wire_assessments'] LOOP
  EXECUTE format('GRANT SELECT,INSERT ON taska.%I TO taska_billing_app',rel);
  EXECUTE format('CREATE TRIGGER immutable_wire_history BEFORE UPDATE OR DELETE ON taska.%I
       FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement()',rel);
 END LOOP;
END $$;
