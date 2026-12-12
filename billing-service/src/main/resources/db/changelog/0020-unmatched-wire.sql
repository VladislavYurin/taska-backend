SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- The original wire entry is the financial source. A source may first appear
-- without a payer. Assignment is an additional immutable assertion, not an edit.
ALTER TABLE taska.wire_receipt_entries ALTER COLUMN payer_ref DROP NOT NULL,
 ADD COLUMN statement_digest bytea CHECK(octet_length(statement_digest)=32),
 ADD CHECK(payer_ref IS NOT NULL OR invoice_id IS NULL);
CREATE TABLE taska.unmatched_bank_receipts(
 id uuid PRIMARY KEY REFERENCES taska.wire_receipt_entries(id),
 observed_at timestamptz NOT NULL
);
INSERT INTO taska.unmatched_bank_receipts(id,observed_at)
 SELECT id,observed_at FROM taska.wire_receipt_entries WHERE invoice_id IS NULL;
CREATE FUNCTION taska.register_unmatched_wire() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 INSERT INTO taska.unmatched_bank_receipts(id,observed_at) VALUES(NEW.id,NEW.observed_at);
 RETURN NULL;
END $$;
CREATE TRIGGER register_unmatched_wire AFTER INSERT ON taska.wire_receipt_entries
 FOR EACH ROW WHEN(NEW.invoice_id IS NULL) EXECUTE FUNCTION taska.register_unmatched_wire();

CREATE TABLE taska.wire_assignments(
 payment_id uuid PRIMARY KEY REFERENCES taska.unmatched_bank_receipts(id),
 company_id uuid NOT NULL, invoice_id uuid NOT NULL,
 payer_ref varchar(200) NOT NULL, evidence_ref varchar(200) NOT NULL,
 evidence_digest bytea NOT NULL CHECK(octet_length(evidence_digest)=32),
 assigned_by uuid NOT NULL, assigned_at timestamptz NOT NULL,
 FOREIGN KEY(company_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
 FOREIGN KEY(company_id,payment_id) REFERENCES taska.payment_facts(tenant_id,id)
);
DO $$
DECLARE rel text;
BEGIN
 FOREACH rel IN ARRAY ARRAY['unmatched_bank_receipts','wire_assignments'] LOOP
  EXECUTE format('GRANT SELECT,INSERT ON taska.%I TO taska_billing_app',rel);
  EXECUTE format('CREATE TRIGGER immutable_wire_history BEFORE UPDATE OR DELETE ON taska.%I
       FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement()',rel);
 END LOOP;
END $$;

-- The new invoice gets its own operation id. Root activation continues to refer
-- to the original creation operation, even through multiple replacements.
CREATE TABLE taska.wire_replacements(
 tenant_id uuid NOT NULL, invoice_id uuid NOT NULL, previous_id uuid NOT NULL,
 creation_operation_id uuid NOT NULL, PRIMARY KEY(tenant_id,invoice_id),
 UNIQUE(tenant_id,previous_id), CHECK(invoice_id<>previous_id),
 FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
 FOREIGN KEY(tenant_id,previous_id) REFERENCES taska.invoices(tenant_id,id)
);
ALTER TABLE taska.refunds ADD UNIQUE(tenant_id,id);
CREATE TABLE taska.wire_return_decisions(
 tenant_id uuid NOT NULL,payment_id uuid NOT NULL,invoice_id uuid NOT NULL,
 refund_id uuid NOT NULL, replacement_id uuid,
 reason text NOT NULL CHECK(reason IN ('LATE_INITIAL','CLOSED_CREATION','EXPIRED_PARTIAL')),
 actor_id uuid NOT NULL,decided_at timestamptz NOT NULL,
 PRIMARY KEY(tenant_id,payment_id), UNIQUE(tenant_id,refund_id),
 FOREIGN KEY(tenant_id,refund_id) REFERENCES taska.refunds(tenant_id,id),
 FOREIGN KEY(tenant_id,payment_id) REFERENCES taska.payment_facts(tenant_id,id),
 FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
 FOREIGN KEY(tenant_id,replacement_id) REFERENCES taska.wire_replacements(tenant_id,invoice_id)
);
CREATE TRIGGER immutable_wire_replacement BEFORE UPDATE OR DELETE ON taska.wire_replacements
 FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement();
CREATE TRIGGER immutable_wire_return BEFORE UPDATE OR DELETE ON taska.wire_return_decisions
 FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement();
