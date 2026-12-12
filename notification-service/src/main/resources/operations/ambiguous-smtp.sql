-- Read within a transaction scoped to one authorized tenant. Never release or retry.
SELECT count(*) AS unresolved, min(sending_at) AS oldest_unconfirmed_at
FROM (
  SELECT sending_at FROM taska.notification_delivery_requests
  WHERE tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid
    AND channel='EMAIL' AND status='ACCEPTED' AND sending_at IS NOT NULL
    AND (lease_until IS NULL OR lease_until<=statement_timestamp())
  UNION ALL
  SELECT sending_at FROM taska.invitation_email_deliveries
  WHERE tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid
    -- Cleanup changes transport eligibility, not the fact of acceptance by SMTP.
    AND status IN ('ACCEPTED','CANCELLED','FAILED') AND sending_at IS NOT NULL
    AND (lease_until IS NULL OR lease_until<=statement_timestamp())
) AS ambiguous
