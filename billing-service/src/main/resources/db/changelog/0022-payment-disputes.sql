SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

CREATE TABLE taska.disputes (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),tenant_id uuid NOT NULL,invoice_id uuid NOT NULL,
 payment_id uuid NOT NULL,allocation_id uuid NOT NULL,external_reference varchar(200) NOT NULL,
 amount_minor bigint NOT NULL CHECK(amount_minor>0),currency text NOT NULL CHECK(currency IN ('EUR','USD')),
 state text NOT NULL CHECK(state IN ('OPEN','NEEDS_REVIEW','WON','LOST','WITHDRAWN')),
 version bigint NOT NULL DEFAULT 1 CHECK(version>0),opened_at timestamptz NOT NULL,
 resolved_at timestamptz,final_outcome text,confirmed_money_fact_id uuid,
 terminal_inbox_id uuid REFERENCES taska.provider_inbox(id),resolved_by uuid,
 UNIQUE(tenant_id,id), UNIQUE(tenant_id,payment_id,external_reference),
 UNIQUE(tenant_id,confirmed_money_fact_id),
 FOREIGN KEY(tenant_id,invoice_id) REFERENCES taska.invoices(tenant_id,id),
 FOREIGN KEY(tenant_id,payment_id) REFERENCES taska.payment_facts(tenant_id,id),
 FOREIGN KEY(tenant_id,allocation_id) REFERENCES taska.payment_allocations(tenant_id,id),
 FOREIGN KEY(tenant_id,confirmed_money_fact_id) REFERENCES taska.payment_facts(tenant_id,id),
 CHECK((state IN ('OPEN','NEEDS_REVIEW'))=(final_outcome IS NULL)),
 CHECK((state='LOST')=(confirmed_money_fact_id IS NOT NULL)),
 CHECK((final_outcome IS NULL)=(resolved_at IS NULL) AND (resolved_at IS NULL)=(terminal_inbox_id IS NULL)
    AND (resolved_by IS NULL)=(resolved_at IS NULL)),
 CHECK(final_outcome IS NULL OR (state='WON' AND final_outcome='WON')
   OR (state='WITHDRAWN' AND final_outcome='WITHDRAWN_CONFIRMED')
   OR (state='LOST' AND final_outcome IN ('LOST_FULL_REFUND','LOST_PARTIAL_COVERAGE_REVOKED')))
);
CREATE INDEX dispute_history ON taska.disputes(tenant_id,opened_at DESC,id DESC);
CREATE INDEX active_payment_disputes ON taska.disputes(tenant_id,payment_id,invoice_id) WHERE final_outcome IS NULL;

CREATE TABLE taska.dispute_observations (
 tenant_id uuid NOT NULL,dispute_id uuid NOT NULL,
 inbox_id uuid PRIMARY KEY REFERENCES taska.provider_inbox(id),
 event_id varchar(200) NOT NULL,observed_outcome text NOT NULL
 CHECK(observed_outcome IN ('OPEN','WON','WITHDRAWN_CONFIRMED','LOST_FULL_REFUND','LOST_PARTIAL_COVERAGE_REVOKED')),
 occurred_at timestamptz NOT NULL, UNIQUE(tenant_id,dispute_id,event_id),
 FOREIGN KEY(tenant_id,dispute_id) REFERENCES taska.disputes(tenant_id,id)
);
CREATE TABLE taska.dispute_commands (
 tenant_id uuid NOT NULL,actor_id uuid NOT NULL,key uuid NOT NULL,dispute_id uuid NOT NULL,
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),response bytea NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(tenant_id,actor_id,key),
 FOREIGN KEY(tenant_id,dispute_id) REFERENCES taska.disputes(tenant_id,id)
);
CREATE TRIGGER dispute_evidence BEFORE UPDATE OR DELETE ON taska.dispute_observations
 FOR EACH ROW EXECUTE FUNCTION taska.protect_provider_source();
CREATE TRIGGER dispute_command BEFORE UPDATE OR DELETE ON taska.dispute_commands
 FOR EACH ROW EXECUTE FUNCTION taska.protect_provider_source();
CREATE FUNCTION taska.guard_dispute() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' OR OLD.final_outcome IS NOT NULL OR NEW.version<>OLD.version+1
 OR (OLD.id,OLD.tenant_id,OLD.invoice_id,OLD.payment_id,OLD.external_reference,OLD.allocation_id,OLD.amount_minor,OLD.currency,OLD.opened_at)
   IS DISTINCT FROM
    (NEW.id,NEW.tenant_id,NEW.invoice_id,NEW.payment_id,NEW.external_reference,NEW.allocation_id,NEW.amount_minor,NEW.currency,NEW.opened_at)
 OR (NEW.final_outcome IS NULL AND (OLD.state<>'OPEN' OR NEW.state<>'NEEDS_REVIEW'))
 OR (NEW.final_outcome IS NOT NULL AND NOT EXISTS (
     SELECT 1 FROM taska.dispute_observations o WHERE o.tenant_id=OLD.tenant_id AND o.dispute_id=OLD.id
      AND o.inbox_id=NEW.terminal_inbox_id AND o.observed_outcome=NEW.final_outcome))
 THEN RAISE EXCEPTION 'Immutable dispute evidence' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER dispute_history BEFORE UPDATE OR DELETE ON taska.disputes
 FOR EACH ROW EXECUTE FUNCTION taska.guard_dispute();
