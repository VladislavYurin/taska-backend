-- These two owner-only projections contain no actor, recipient, contact or payment payload.
-- They are maintained in the transaction changing the source. Samplers see only three rows.
SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;
CREATE TABLE taska.quota_observed_counters (
 company uuid NOT NULL, resource text NOT NULL, reserved bigint NOT NULL, PRIMARY KEY(company,resource)
);
CREATE TABLE taska.quota_observed_active (
 reservation uuid PRIMARY KEY, company uuid NOT NULL, resource text NOT NULL,
 amount bigint NOT NULL, created_at timestamptz NOT NULL
);
REVOKE ALL ON taska.quota_observed_active, taska.quota_observed_counters FROM PUBLIC;
CREATE FUNCTION taska.observe_quota() RETURNS trigger LANGUAGE plpgsql
 SECURITY DEFINER SET search_path=pg_catalog AS $fn$
BEGIN
 IF TG_TABLE_NAME='quota_counters' THEN
   IF TG_OP='DELETE' THEN
     DELETE FROM taska.quota_observed_counters WHERE company=OLD.tenant_id AND resource=OLD.resource;
   ELSE
     INSERT INTO taska.quota_observed_counters VALUES(NEW.tenant_id,NEW.resource,NEW.reserved)
       ON CONFLICT(company,resource) DO UPDATE SET reserved=excluded.reserved;
   END IF;
 ELSE
   IF TG_OP<>'INSERT' THEN
     DELETE FROM taska.quota_observed_active WHERE reservation=OLD.id;
   END IF;
   IF TG_OP<>'DELETE' AND NEW.state='ACTIVE' THEN
     INSERT INTO taska.quota_observed_active VALUES(NEW.id,NEW.tenant_id,NEW.resource,NEW.amount,NEW.created_at);
   END IF;
 END IF;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION taska.observe_quota() FROM PUBLIC;
CREATE TRIGGER quota_counts AFTER INSERT OR UPDATE OF reserved OR DELETE ON taska.quota_counters
 FOR EACH ROW EXECUTE FUNCTION taska.observe_quota();
CREATE TRIGGER quota_active AFTER INSERT OR UPDATE OF state,amount OR DELETE ON taska.quota_reservations
 FOR EACH ROW EXECUTE FUNCTION taska.observe_quota();
CREATE POLICY telemetry_upgrade ON taska.quota_counters FOR SELECT TO taska_tenant_migrator USING (true);
CREATE POLICY telemetry_upgrade ON taska.quota_reservations FOR SELECT TO taska_tenant_migrator USING (true);
INSERT INTO taska.quota_observed_counters SELECT tenant_id,resource,reserved FROM taska.quota_counters;
INSERT INTO taska.quota_observed_active
 SELECT id,tenant_id,resource,amount,created_at FROM taska.quota_reservations WHERE state='ACTIVE';
DROP POLICY telemetry_upgrade ON taska.quota_counters;
DROP POLICY telemetry_upgrade ON taska.quota_reservations;
CREATE VIEW taska.quota_observation WITH (security_barrier=true) AS
 WITH active AS (
  SELECT company,resource,min(created_at) AS created_at,sum(amount) AS reserved
   FROM taska.quota_observed_active GROUP BY company,resource
 ), by_kind AS (
  SELECT resource,
     count(*) FILTER(WHERE coalesce(a.reserved,0)<>coalesce(c.reserved,0)) AS drift,
     greatest(0,extract(epoch FROM statement_timestamp()-min(created_at)))::bigint AS age
   FROM taska.quota_observed_counters c FULL JOIN active a USING(company,resource) GROUP BY resource
 )
 SELECT resource,coalesce(drift,0) AS drift,coalesce(age,0) AS age FROM
 (VALUES('PROJECT'),('SEAT'),('STORAGE_BYTES')) AS kinds(resource)
 LEFT JOIN by_kind USING(resource);
GRANT SELECT ON taska.quota_observation TO taska_tenant_app;
