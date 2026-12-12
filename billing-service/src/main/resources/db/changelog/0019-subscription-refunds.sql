SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Only the operator can publish the complete set of bank holidays for an approved version.
CREATE TABLE taska.wire_refund_calendars (
  calendar_version varchar(120) NOT NULL,
  environment varchar(10) NOT NULL CHECK(environment IN ('SANDBOX','LIVE')),
  digest text NOT NULL CHECK(digest ~ '^[0-9a-f]{64}$'),
  valid_from date NOT NULL,
  valid_until date NOT NULL CHECK(valid_until>=valid_from),
  holidays date[] NOT NULL,
  PRIMARY KEY(calendar_version, environment)
);
GRANT SELECT ON taska.wire_refund_calendars TO taska_billing_app;

CREATE TABLE taska.invoice_refund_requests (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL,
  invoice_id uuid NOT NULL,
  payment_id uuid NOT NULL,
  requested_by uuid NOT NULL,
  requested_at timestamptz NOT NULL,
  source_method text NOT NULL CHECK(source_method IN ('WIRE','PSP')),
  state text NOT NULL CHECK(state IN ('REQUESTED','APPROVED','REJECTED','SUBMITTING','UNKNOWN','CONFIRMED','FAILED')),
  amount_minor bigint NOT NULL CHECK(amount_minor>0),
  currency text NOT NULL CHECK(currency IN ('EUR','USD')),
  version bigint NOT NULL CHECK(version>0),
  snapshot bytea NOT NULL,
  external_reference varchar(200),
  evidence_completed_at timestamptz,
  decision_due_at timestamptz,
  send_due_at timestamptz,
  decided_at timestamptz,
  submitted_at timestamptz,
  confirmed_at timestamptz,
  UNIQUE(tenant_id,id),
  FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
  FOREIGN KEY(tenant_id,payment_id) REFERENCES taska.payment_facts(tenant_id,id),
  CHECK((source_method='WIRE' AND currency='EUR') OR source_method='PSP'),
  CHECK((decision_due_at IS NULL)=(send_due_at IS NULL) AND (send_due_at IS NULL)=(evidence_completed_at IS NULL)),
  CHECK(evidence_completed_at IS NULL OR (source_method='WIRE' AND send_due_at=decision_due_at AND send_due_at>evidence_completed_at)),
  CHECK(source_method<>'WIRE' OR state IN ('REQUESTED','REJECTED') OR evidence_completed_at IS NOT NULL),
  CHECK((state='CONFIRMED')=(confirmed_at IS NOT NULL))
);
CREATE UNIQUE INDEX one_subscription_refund ON taska.invoice_refund_requests(tenant_id,invoice_id)
 WHERE state NOT IN ('REJECTED','FAILED');
CREATE UNIQUE INDEX wire_refund_reference ON taska.invoice_refund_requests(external_reference)
 WHERE external_reference IS NOT NULL AND source_method='WIRE';
CREATE INDEX refund_history ON taska.invoice_refund_requests(tenant_id,requested_at DESC,id DESC);
CREATE INDEX wire_refund_overdue ON taska.invoice_refund_requests(tenant_id,send_due_at)
 WHERE submitted_at IS NULL AND state IN ('REQUESTED','APPROVED');

-- A late decision or bank return stays actionable. This tenant-scoped queue carries no buyer data.
CREATE VIEW taska.overdue_wire_refunds WITH (security_invoker=true) AS
 SELECT tenant_id,id AS refund_id,state,decision_due_at,send_due_at
 FROM taska.invoice_refund_requests
 WHERE source_method='WIRE' AND state IN ('REQUESTED','APPROVED')
   AND submitted_at IS NULL AND send_due_at < statement_timestamp();
GRANT SELECT ON taska.overdue_wire_refunds TO taska_billing_app;

CREATE TABLE taska.refund_commands (
  tenant_id uuid NOT NULL,
  actor_id uuid NOT NULL,
  key uuid NOT NULL,
  refund_id uuid NOT NULL,
  action text NOT NULL,
  request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
  decision_reason varchar(1000),
  evidence_reference varchar(200),
  response bytea NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(tenant_id,actor_id,key),
  FOREIGN KEY(tenant_id,refund_id) REFERENCES taska.invoice_refund_requests(tenant_id,id)
);
CREATE FUNCTION taska.guard_refund_history() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' OR TG_TABLE_NAME<>'invoice_refund_requests' THEN
   RAISE EXCEPTION 'Immutable refund history' USING ERRCODE='23514';
 END IF;
 IF (NEW.id,NEW.tenant_id,NEW.invoice_id,NEW.payment_id,NEW.requested_by,NEW.requested_at,NEW.amount_minor,NEW.currency,NEW.source_method)
    IS DISTINCT FROM (OLD.id,OLD.tenant_id,OLD.invoice_id,OLD.payment_id,OLD.requested_by,OLD.requested_at,OLD.amount_minor,OLD.currency,OLD.source_method)
    OR NEW.version<>OLD.version+1 OR OLD.state IN ('CONFIRMED','REJECTED','FAILED')
    OR (OLD.state='REQUESTED' AND NEW.state NOT IN ('REQUESTED','APPROVED','REJECTED'))
    OR (OLD.state='APPROVED' AND NEW.state<>'SUBMITTING')
    OR (OLD.state IN ('SUBMITTING','UNKNOWN') AND NEW.state NOT IN ('SUBMITTING','UNKNOWN','CONFIRMED','FAILED'))
    OR (OLD.evidence_completed_at IS NOT NULL AND
       (OLD.evidence_completed_at,OLD.decision_due_at,OLD.send_due_at) IS DISTINCT FROM
       (NEW.evidence_completed_at,NEW.decision_due_at,NEW.send_due_at))
    OR (OLD.decided_at IS NOT NULL AND OLD.decided_at IS DISTINCT FROM NEW.decided_at)
    OR (OLD.submitted_at IS NOT NULL AND OLD.submitted_at IS DISTINCT FROM NEW.submitted_at)
    OR (OLD.external_reference IS NOT NULL AND OLD.external_reference IS DISTINCT FROM NEW.external_reference)
 THEN RAISE EXCEPTION 'Invalid refund transition' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER refund_history BEFORE UPDATE OR DELETE ON taska.invoice_refund_requests
 FOR EACH ROW EXECUTE FUNCTION taska.guard_refund_history();
CREATE TRIGGER immutable_refund_command BEFORE UPDATE OR DELETE ON taska.refund_commands
 FOR EACH ROW EXECUTE FUNCTION taska.guard_refund_history();
CREATE TRIGGER immutable_wire_refund_calendar BEFORE UPDATE OR DELETE ON taska.wire_refund_calendars
 FOR EACH ROW EXECUTE FUNCTION taska.guard_refund_history();
