SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- One immutable command log. Each row points to exactly one kind of return.
ALTER TABLE taska.refund_commands ALTER COLUMN refund_id DROP NOT NULL,
 ADD COLUMN excess_id uuid,
 ADD CONSTRAINT exactly_one_return CHECK(num_nonnulls(refund_id,excess_id)=1);
-- Match company too. The global primary key never grants cross-company access.
ALTER TABLE taska.refunds ADD UNIQUE(tenant_id,id);
ALTER TABLE taska.refund_commands ADD FOREIGN KEY(tenant_id,excess_id) REFERENCES taska.refunds(tenant_id,id);

CREATE VIEW taska.excess_return_details WITH (security_invoker=true) AS
 SELECT r.*,c.invoice_id,c.version,a.actor_id AS requested_by
 FROM taska.refunds r JOIN taska.settlement_cases c ON c.tenant_id=r.tenant_id AND c.id=r.case_id
 JOIN taska.settlement_case_commands a ON a.tenant_id=r.tenant_id AND a.case_id=r.case_id AND a.action='REQUEST_RETURN'
 JOIN taska.wire_assessments w ON w.payment_id=r.payment_fact_id
 JOIN taska.payment_settlements s ON s.id=w.decision_id AND s.tenant_id=c.tenant_id AND s.invoice_id=c.invoice_id AND s.outcome='APPLIED'
 JOIN taska.invoices i ON i.tenant_id=c.tenant_id AND i.id=c.invoice_id AND i.purpose='INITIAL'
 WHERE c.kind='OVERPAYMENT' AND r.method='WIRE';
GRANT SELECT ON taska.excess_return_details TO taska_billing_app;
