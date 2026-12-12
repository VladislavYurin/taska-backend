-- Owner-private materializations. Only fixed-size aggregates are granted to the sampler.
SET LOCAL search_path=pg_catalog;
CREATE TABLE taska.work_quarantine_markers (
 source_table name NOT NULL, company uuid NOT NULL, operation uuid NOT NULL,
 purpose text NOT NULL CHECK (purpose IN ('OUTBOX','INVITATION','EMAIL','EXPORT')),
 PRIMARY KEY (source_table,company,operation)
);
REVOKE ALL ON taska.work_quarantine_markers FROM PUBLIC;
CREATE VIEW taska.work_quarantine_depth WITH (security_barrier=true) AS
 SELECT purpose,count(*) AS depth FROM taska.work_quarantine_markers GROUP BY purpose;

CREATE FUNCTION taska.observe_quarantine() RETURNS trigger LANGUAGE plpgsql
 SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE mark boolean:=false; op uuid;
BEGIN
 IF TG_OP<>'INSERT' THEN
   IF TG_TABLE_NAME='invitation_private_dispatch' THEN op:=OLD.event_id;
   ELSE op:=OLD.id; END IF;
   DELETE FROM taska.work_quarantine_markers
      WHERE source_table=TG_TABLE_NAME AND company=OLD.tenant_id AND operation=op;
 END IF;
 IF TG_OP='DELETE' THEN RETURN NULL; END IF;
 IF TG_TABLE_NAME='invitation_private_dispatch' THEN
   op:=NEW.event_id;
   mark:=NEW.work_failure='QUARANTINED';
 ELSIF TG_TABLE_NAME='outbox_events' THEN
   op:=NEW.id;
   IF TG_ARGV[1]='code' THEN mark:=NEW.status='FAILED' AND NEW.last_error_code='QUARANTINED';
   ELSE mark:=NEW.status='FAILED' AND NEW.last_error_message='QUARANTINED';
   END IF;
 ELSE
   op:=NEW.id;
   mark:=NEW.status='FAILED' AND NEW.last_error='ATTEMPTS_EXHAUSTED';
 END IF;
 IF mark AND NEW.tenant_id IS NOT NULL THEN
   INSERT INTO taska.work_quarantine_markers VALUES(TG_TABLE_NAME,NEW.tenant_id,op,TG_ARGV[0])
    ON CONFLICT DO NOTHING;
 END IF;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION taska.observe_quarantine() FROM PUBLIC;

DO $setup$
DECLARE
 target text:=current_setting('taska.work_service');
 native boolean:=current_setting('taska.work_native')='true';
 q text; lane text; selector text; op text; kind text;
BEGIN
 IF target NOT IN ('tenant','notification','billing','project','issue') THEN RAISE EXCEPTION 'Invalid telemetry owner'; END IF;
 IF native THEN
   IF current_user<>'taska_'||target||'_migrator' THEN RAISE EXCEPTION 'Invalid migration role'; END IF;
   EXECUTE format('GRANT SELECT ON taska.work_quarantine_depth TO %I','taska_'||target||'_job');
   IF target IN ('tenant','notification') THEN
     EXECUTE format('GRANT SELECT ON taska.work_quarantine_depth TO %I','taska_'||target||'_app');
   END IF;
 END IF;
 FOREACH q IN ARRAY CASE target
     WHEN 'tenant' THEN ARRAY['outbox_events','invitation_private_dispatch']
     WHEN 'notification' THEN ARRAY['notification_delivery_requests','invitation_email_deliveries']
     ELSE ARRAY['outbox_events'] END
 LOOP
   op:='id'; kind:='text';
   IF q='outbox_events' THEN
      lane:='OUTBOX';
      IF target IN ('tenant','billing') THEN
        kind:='code'; selector:='status=''FAILED'' AND last_error_code=''QUARANTINED''';
      ELSE selector:='status=''FAILED'' AND last_error_message=''QUARANTINED'''; END IF;
   ELSIF q='invitation_private_dispatch' THEN
     lane:='INVITATION'; op:='event_id'; selector:='work_failure=''QUARANTINED''';
   ELSE
     lane:='EMAIL'; selector:='status=''FAILED'' AND last_error=''ATTEMPTS_EXHAUSTED''';
   END IF;
   EXECUTE format('CREATE TRIGGER observe_quarantine AFTER INSERT OR UPDATE OR DELETE ON taska.%I
        FOR EACH ROW EXECUTE FUNCTION taska.observe_quarantine(%L,%L)',q,lane,kind);
   IF native AND q<>'invitation_private_dispatch' THEN
     EXECUTE format('CREATE POLICY telemetry_upgrade ON taska.%I FOR SELECT TO %I USING (true)',q,current_user);
   END IF;
   EXECUTE format('INSERT INTO taska.work_quarantine_markers SELECT %L,tenant_id,%I,%L
        FROM taska.%I WHERE tenant_id IS NOT NULL AND (%s)',q,op,lane,q,selector);
   IF native AND q<>'invitation_private_dispatch' THEN
     EXECUTE format('DROP POLICY telemetry_upgrade ON taska.%I',q);
   END IF;
 END LOOP;
END $setup$;
