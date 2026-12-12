-- Shared SYSTEM queue metadata. No user identifiers, business data or credentials.
SET LOCAL search_path=pg_catalog;
CREATE TABLE taska.tenant_work_partitions (
  tenant_id uuid PRIMARY KEY,
  next_due_at timestamptz,
  lease_owner text,
  lease_expires_at timestamptz,
  version bigint NOT NULL DEFAULT 1 CHECK(version>0),
  CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);
CREATE INDEX tenant_work_ready ON taska.tenant_work_partitions(next_due_at,tenant_id);
-- Separate wakeups prevent one consumer (e.g. delivery) from swallowing an export signal.
CREATE TABLE taska.tenant_work_signals (
  tenant_id uuid NOT NULL REFERENCES taska.tenant_work_partitions(tenant_id),
  purpose text NOT NULL CHECK(purpose IN ('OUTBOX','EMAIL','INVITATION','EXPORT')),
  due_at timestamptz,
  served_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
  PRIMARY KEY (tenant_id,purpose)
);
CREATE INDEX tenant_work_turn ON taska.tenant_work_signals(purpose,served_at,due_at,tenant_id)
 WHERE due_at IS NOT NULL;

CREATE FUNCTION taska.wake_tenant_work(company uuid, lane text, due timestamptz)
 RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $fn$
BEGIN
 IF company IS NULL OR due IS NULL THEN RETURN; END IF;
 INSERT INTO taska.tenant_work_partitions AS p(tenant_id,next_due_at)
  VALUES(company,due) ON CONFLICT(tenant_id)
  DO UPDATE SET next_due_at=least(p.next_due_at,excluded.next_due_at);
 INSERT INTO taska.tenant_work_signals AS s(tenant_id,purpose,due_at)
  VALUES(company,lane,due) ON CONFLICT(tenant_id,purpose)
  DO UPDATE SET due_at=least(s.due_at,excluded.due_at), generation=s.generation+1;
END $fn$;
REVOKE ALL ON FUNCTION taska.wake_tenant_work(uuid,text,timestamptz) FROM PUBLIC;

CREATE FUNCTION taska.wake_queue_owner() RETURNS trigger LANGUAGE plpgsql
 SECURITY DEFINER SET search_path=pg_catalog AS $fn$
BEGIN
 IF TG_TABLE_NAME='outbox_events' THEN
   IF NEW.status='NEW' THEN
     PERFORM taska.wake_tenant_work(NEW.tenant_id,'OUTBOX',NEW.work_due_at);
   END IF;
 ELSIF TG_TABLE_NAME='tenant_export_dispatch' THEN
   PERFORM taska.wake_tenant_work(NEW.tenant_id,'EXPORT',NEW.due_at);
 ELSIF TG_TABLE_NAME='invitation_private_dispatch' THEN
   IF NEW.delivery_finished_at IS NULL THEN
     PERFORM taska.wake_tenant_work(NEW.tenant_id,'INVITATION',NEW.next_attempt_at);
   END IF;
 ELSIF TG_TABLE_NAME IN ('notification_delivery_requests','invitation_email_deliveries') THEN
   IF NEW.status IN ('PENDING','ACCEPTED') THEN
     PERFORM taska.wake_tenant_work(NEW.tenant_id,'EMAIL',NEW.next_attempt_at);
   END IF;
 END IF;
 RETURN NEW;
END $fn$;
REVOKE ALL ON FUNCTION taska.wake_queue_owner() FROM PUBLIC;

CREATE FUNCTION taska.attach_export_dispatch() RETURNS void LANGUAGE plpgsql
 SET search_path=pg_catalog AS $fn$
BEGIN
 IF to_regclass('taska.tenant_export_dispatch') IS NULL THEN RETURN; END IF;
 CREATE OR REPLACE TRIGGER wake_export_dispatch AFTER INSERT OR UPDATE OF due_at
   ON taska.tenant_export_dispatch FOR EACH ROW EXECUTE FUNCTION taska.wake_queue_owner();
 PERFORM taska.wake_tenant_work(tenant_id,'EXPORT',min(due_at))
   FROM taska.tenant_export_dispatch GROUP BY tenant_id ORDER BY tenant_id;
END $fn$;
REVOKE ALL ON FUNCTION taska.attach_export_dispatch() FROM PUBLIC;
-- Role-level grants keep the shared RLS audit profile intact. The job role can only
-- change transport facts, under a live fence in the original company.
CREATE FUNCTION taska.guard_outbox_job() RETURNS trigger LANGUAGE plpgsql
 SET search_path=pg_catalog AS $fn$
DECLARE allowed text[]:=ARRAY['status','work_due_at','work_epoch','processing_started_at','attempts',
                              'published_at','last_error_code','last_error_message'];
BEGIN
 IF current_user='taska_'||TG_ARGV[0]||'_job' AND (
   (to_jsonb(NEW)-allowed) IS DISTINCT FROM (to_jsonb(OLD)-allowed)
   OR OLD.status NOT IN ('NEW','PROCESSING')
   OR NOT EXISTS(SELECT FROM taska.tenant_work_partitions p
     WHERE p.tenant_id=OLD.tenant_id AND p.version=NEW.work_epoch
       AND p.lease_owner=current_setting('app.work_lease',true) AND p.lease_owner LIKE 'OUTBOX/%'
       AND p.lease_expires_at>clock_timestamp())) THEN
   RAISE EXCEPTION 'Invalid outbox job transition' USING ERRCODE='42501';
 END IF;
 RETURN NEW;
END $fn$;
REVOKE ALL ON FUNCTION taska.guard_outbox_job() FROM PUBLIC;

DO $migration$
DECLARE
  target text:=current_setting('taska.work_service');
  app text:='taska_'||target||'_app';
  job text:='taska_'||target||'_job';
  dispatcher text:='taska_'||target||'_dispatcher';
  native boolean:=current_setting('taska.work_native')='true';
  q text;
BEGIN
 IF target NOT IN ('tenant','project','issue','notification','billing','workflow') THEN
   RAISE EXCEPTION 'Unrecognized work queue';
 END IF;
 REVOKE ALL ON taska.tenant_work_partitions,taska.tenant_work_signals FROM PUBLIC;
 IF native THEN
   IF current_user <> 'taska_'||target||'_migrator' THEN RAISE EXCEPTION 'Invalid migration role'; END IF;
   FOREACH q IN ARRAY ARRAY[job,dispatcher] LOOP
      EXECUTE format('GRANT SELECT, UPDATE ON taska.tenant_work_partitions,taska.tenant_work_signals TO %I',q);
   END LOOP;
   IF target IN ('tenant','notification') THEN
     EXECUTE format('GRANT SELECT,UPDATE ON taska.tenant_work_partitions,taska.tenant_work_signals TO %I',app);
   END IF;
 END IF;
 IF target IN ('tenant','project','issue','billing') THEN
   ALTER TABLE taska.outbox_events ADD COLUMN work_due_at timestamptz NOT NULL DEFAULT now(),
     ADD COLUMN work_epoch bigint NOT NULL DEFAULT 0 CHECK(work_epoch>=0);
   CREATE INDEX outbox_partition_due ON taska.outbox_events(tenant_id,work_due_at,created_at,id)
     WHERE status IN ('NEW','PROCESSING');
   CREATE TRIGGER wake_outbox AFTER INSERT OR UPDATE OF status,work_due_at ON taska.outbox_events
    FOR EACH ROW EXECUTE FUNCTION taska.wake_queue_owner();
   IF native THEN
     EXECUTE format('GRANT SELECT,UPDATE ON taska.outbox_events TO %I',job);
     EXECUTE format('CREATE TRIGGER outbox_job_guard BEFORE UPDATE ON taska.outbox_events
          FOR EACH ROW EXECUTE FUNCTION taska.guard_outbox_job(%L)',target);
     -- A temporary migration-only policy allows the owner to backfill routing, not to change payloads.
     EXECUTE format('CREATE POLICY work_upgrade ON taska.outbox_events FOR SELECT TO %I USING (true)',current_user);
   END IF;
   PERFORM taska.wake_tenant_work(tenant_id,'OUTBOX',min(work_due_at)) FROM taska.outbox_events
     WHERE status IN ('NEW','PROCESSING') AND tenant_id IS NOT NULL GROUP BY tenant_id ORDER BY tenant_id;
   IF native THEN DROP POLICY work_upgrade ON taska.outbox_events; END IF;
 END IF;
 IF target='tenant' THEN
   PERFORM taska.attach_export_dispatch();
   ALTER TABLE taska.invitation_private_dispatch ADD COLUMN work_epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN technical_failures integer NOT NULL DEFAULT 0 CHECK(technical_failures>=0),
    ADD COLUMN work_failure text CHECK(work_failure IN ('QUARANTINED','PERMANENT'));
   GRANT UPDATE(work_epoch,technical_failures,work_failure) ON taska.invitation_private_dispatch TO taska_tenant_app;
   CREATE TRIGGER wake_invitation_dispatch AFTER INSERT OR UPDATE OF next_attempt_at ON taska.invitation_private_dispatch
    FOR EACH ROW EXECUTE FUNCTION taska.wake_queue_owner();
   PERFORM taska.wake_tenant_work(tenant_id,'INVITATION',min(next_attempt_at)) FROM taska.invitation_private_dispatch
      WHERE delivery_finished_at IS NULL GROUP BY tenant_id ORDER BY tenant_id;
 ELSIF target='notification' THEN
   FOREACH q IN ARRAY ARRAY['notification_delivery_requests','invitation_email_deliveries'] LOOP
     EXECUTE format('ALTER TABLE taska.%I ADD COLUMN sending_at timestamptz',q);
     EXECUTE format('CREATE TRIGGER wake_delivery AFTER INSERT OR UPDATE OF next_attempt_at ON taska.%I
        FOR EACH ROW EXECUTE FUNCTION taska.wake_queue_owner()',q);
     EXECUTE format('CREATE POLICY work_upgrade ON taska.%I FOR SELECT TO %I USING (true)',q,current_user);
     EXECUTE format('SELECT taska.wake_tenant_work(tenant_id,''EMAIL'',min(next_attempt_at)) FROM taska.%I
        WHERE status IN (''PENDING'',''ACCEPTED'') GROUP BY tenant_id ORDER BY tenant_id',q);
     EXECUTE format('DROP POLICY work_upgrade ON taska.%I',q);
   END LOOP;
 END IF;
END $migration$;
