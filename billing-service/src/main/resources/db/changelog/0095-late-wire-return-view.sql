SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Сохраняем исходную проекцию переплаты и добавляем подтверждённые решения о поздних переводах.
CREATE OR REPLACE VIEW taska.excess_return_details WITH (security_invoker=true) AS
 SELECT r.*,c.invoice_id,c.version,a.actor_id AS requested_by,'OVERPAYMENT'::text AS return_reason
 FROM taska.refunds r JOIN taska.settlement_cases c ON c.tenant_id=r.tenant_id AND c.id=r.case_id
 JOIN taska.settlement_case_commands a ON a.tenant_id=r.tenant_id AND a.case_id=r.case_id AND a.action='REQUEST_RETURN'
 JOIN taska.wire_assessments w ON w.payment_id=r.payment_fact_id
 JOIN taska.payment_settlements s ON s.id=w.decision_id AND s.tenant_id=c.tenant_id AND s.invoice_id=c.invoice_id AND s.outcome='APPLIED'
 JOIN taska.invoices i ON i.tenant_id=c.tenant_id AND i.id=c.invoice_id AND i.purpose='INITIAL'
 WHERE c.kind='OVERPAYMENT' AND r.method='WIRE'
 UNION ALL
 SELECT r.*,d.invoice_id,c.version,d.actor_id AS requested_by,d.reason AS return_reason
 FROM taska.refunds r
 JOIN taska.settlement_cases c ON c.tenant_id=r.tenant_id AND c.id=r.case_id AND c.payment_fact_id=r.payment_fact_id
 JOIN taska.wire_return_decisions d ON d.tenant_id=r.tenant_id AND d.refund_id=r.id
   AND d.payment_id=r.payment_fact_id AND d.invoice_id=c.invoice_id
 WHERE c.kind='LATE' AND r.method='WIRE';
