SET LOCAL ROLE taska_billing_migrator;
SET LOCAL search_path=pg_catalog;

-- Historical subscriptions predate this mechanism; new rows retain their real creation time.
ALTER TABLE taska.subscriptions ADD COLUMN created_at timestamptz NOT NULL DEFAULT '-infinity';
ALTER TABLE taska.subscriptions ALTER COLUMN created_at SET DEFAULT clock_timestamp();

-- Global catalog dispatch metadata only. No financial, user or entitlement payload.
CREATE TABLE taska.catalog_subscriber_routes (tenant_id uuid PRIMARY KEY);
CREATE FUNCTION taska.register_catalog_subscriber() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 INSERT INTO taska.catalog_subscriber_routes(tenant_id) VALUES(NEW.tenant_id) ON CONFLICT DO NOTHING;
 RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION taska.register_catalog_subscriber() FROM PUBLIC;
CREATE TRIGGER catalog_subscriber_route AFTER INSERT ON taska.subscriptions
 FOR EACH ROW EXECUTE FUNCTION taska.register_catalog_subscriber();
-- Only the NOLOGIN schema owner can backfill. This temporary policy never applies to runtime roles.
CREATE POLICY catalog_route_backfill ON taska.subscriptions FOR SELECT
 TO taska_billing_migrator USING (true);
INSERT INTO taska.catalog_subscriber_routes SELECT tenant_id FROM taska.subscriptions;
DROP POLICY catalog_route_backfill ON taska.subscriptions;
REVOKE ALL ON TABLE taska.catalog_subscriber_routes FROM PUBLIC,taska_billing_app,
 taska_billing_admin,taska_billing_job,taska_billing_dispatcher;
GRANT SELECT(tenant_id) ON taska.catalog_subscriber_routes TO taska_billing_app;

CREATE TABLE taska.catalog_notice_scan (
 id text PRIMARY KEY CHECK(id='plan-terms'),
 last_tenant_id uuid
);
INSERT INTO taska.catalog_notice_scan(id) VALUES('plan-terms');
GRANT SELECT ON taska.catalog_notice_scan TO taska_billing_app;
GRANT UPDATE(last_tenant_id) ON taska.catalog_notice_scan TO taska_billing_app;

CREATE TABLE taska.change_notices (
 id uuid PRIMARY KEY,
 tenant_id uuid NOT NULL REFERENCES taska.subscriptions(tenant_id),
 new_plan_version_id uuid NOT NULL REFERENCES taska.catalog_plan_versions(id),
 previous_plan_version_id uuid NOT NULL REFERENCES taska.catalog_plan_versions(id),
 mandatory_inbox_id uuid,
 inbox_created_at timestamptz,
 effective_at timestamptz,
 warning_seconds bigint NOT NULL CHECK(warning_seconds BETWEEN 86400 AND 31536000),
 state text NOT NULL DEFAULT 'PENDING_INBOX'
   CHECK(state IN ('PENDING_INBOX','NOTICE_CREATED','APPLIED','SUPERSEDED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 applied_at timestamptz,
 UNIQUE(tenant_id,id), UNIQUE(tenant_id,new_plan_version_id),
 CHECK((mandatory_inbox_id IS NULL)=(inbox_created_at IS NULL)),
 CHECK(effective_at IS NULL OR (inbox_created_at IS NOT NULL AND effective_at>=inbox_created_at)),
 CHECK(state NOT IN ('NOTICE_CREATED','APPLIED') OR inbox_created_at IS NOT NULL),
 CHECK(state<>'APPLIED' OR (applied_at IS NOT NULL AND effective_at IS NOT NULL))
);
CREATE INDEX change_notices_due ON taska.change_notices(tenant_id,effective_at,id)
 WHERE state IN ('PENDING_INBOX','NOTICE_CREATED');
CREATE FUNCTION taska.protect_terms_notice() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Immutable terms notice history' USING ERRCODE='23514'; END IF;
 IF (NEW.id,NEW.tenant_id,NEW.new_plan_version_id,NEW.previous_plan_version_id,NEW.warning_seconds,NEW.created_at)
    IS DISTINCT FROM
    (OLD.id,OLD.tenant_id,OLD.new_plan_version_id,OLD.previous_plan_version_id,OLD.warning_seconds,OLD.created_at)
 OR (OLD.inbox_created_at IS NOT NULL AND
    (NEW.mandatory_inbox_id,NEW.inbox_created_at) IS DISTINCT FROM (OLD.mandatory_inbox_id,OLD.inbox_created_at))
 OR (OLD.effective_at IS NOT NULL AND NEW.effective_at IS DISTINCT FROM OLD.effective_at)
 OR (OLD.state IN ('APPLIED','SUPERSEDED') AND NEW IS DISTINCT FROM OLD)
 THEN RAISE EXCEPTION 'Immutable terms notice facts' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_terms_notice BEFORE UPDATE OR DELETE ON taska.change_notices
 FOR EACH ROW EXECUTE FUNCTION taska.protect_terms_notice();
