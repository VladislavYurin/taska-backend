SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Previous releases used a 24h target. Freeze that value on historical documents.
ALTER TABLE taska.wire_receipt_entries ADD COLUMN reconciliation_seconds integer NOT NULL DEFAULT 86400
 CHECK(reconciliation_seconds BETWEEN 1 AND 31536000);
CREATE VIEW taska.wire_reconciliation_targets WITH(security_invoker=true) AS
 SELECT e.id, coalesce(e.occurred_at,p.occurred_at) + e.reconciliation_seconds*interval '1 second' AS target_at
 FROM taska.wire_receipt_entries e
 LEFT JOIN LATERAL (
   SELECT d.occurred_at FROM taska.wire_evidence_refinements d
    WHERE d.payment_id=e.id ORDER BY d.verified_at,d.id LIMIT 1
 ) p ON e.occurred_at IS NULL;
GRANT SELECT ON taska.wire_reconciliation_targets TO taska_billing_app;
CREATE INDEX wire_evidence_first ON taska.wire_evidence_refinements(payment_id,verified_at,id);

ALTER TABLE taska.catalog_notice_scan DROP CONSTRAINT catalog_notice_scan_id_check;
ALTER TABLE taska.catalog_notice_scan ADD CHECK(id IN ('plan-terms','wire-renewal'));
INSERT INTO taska.catalog_notice_scan(id) VALUES('wire-renewal');

-- Created in the invoice transaction. Notification-service owns mandatory inbox, email,
-- new-owner selection and delivery retry. Billing retains no addresses or contact data.
CREATE TABLE taska.wire_renewal_notices (
 tenant_id uuid NOT NULL,notice_id uuid NOT NULL, source_period_id uuid NOT NULL,
 invoice_id uuid NOT NULL, issued_at timestamptz NOT NULL,
 PRIMARY KEY(tenant_id,notice_id), UNIQUE(tenant_id,source_period_id), UNIQUE(tenant_id,invoice_id),
 FOREIGN KEY(tenant_id,source_period_id) REFERENCES taska.subscription_periods(tenant_id,id),
 FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id)
);
CREATE TABLE taska.wire_renewal_receipts (
 tenant_id uuid NOT NULL,notice_id uuid NOT NULL, inbox_id uuid NOT NULL, created_at timestamptz NOT NULL,
 PRIMARY KEY(tenant_id,notice_id), UNIQUE(tenant_id,inbox_id),
 FOREIGN KEY(tenant_id,notice_id) REFERENCES taska.wire_renewal_notices(tenant_id,notice_id)
);
CREATE TRIGGER immutable_renewal_notice BEFORE UPDATE OR DELETE ON taska.wire_renewal_notices
 FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement();
CREATE TRIGGER immutable_renewal_receipt BEFORE UPDATE OR DELETE ON taska.wire_renewal_receipts
 FOR EACH ROW EXECUTE FUNCTION taska.protect_settlement();
