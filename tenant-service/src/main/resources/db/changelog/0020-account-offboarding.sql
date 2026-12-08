SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;

CREATE TABLE taska.account_offboarding (
 user_id uuid PRIMARY KEY,
 operation_id uuid NOT NULL UNIQUE,
 state text NOT NULL CHECK(state IN ('CHECKING','ADMISSION_CLOSED','REMOVING_MEMBERSHIPS','COMPLETED','CANCELLED')),
 fence bigint NOT NULL DEFAULT 1 CHECK(fence>0),
 version bigint NOT NULL DEFAULT 1 CHECK(version>0),
 started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 completed_at timestamptz,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE taska.account_offboarding ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.account_offboarding FORCE ROW LEVEL SECURITY;
CREATE POLICY account_offboarding_owner ON taska.account_offboarding TO taska_tenant_migrator
 USING(true) WITH CHECK(true);
REVOKE ALL ON taska.account_offboarding FROM PUBLIC,taska_tenant_app,taska_tenant_admin,taska_tenant_job,taska_tenant_dispatcher;

-- Cross-company reads are confined to non-login owner functions, never app policies.
CREATE POLICY account_offboarding_registry ON taska.tenants FOR SELECT TO taska_tenant_migrator
 USING(current_setting('app.account_offboarding_read',true)='on');
CREATE POLICY account_offboarding_memberships ON taska.tenant_memberships FOR SELECT TO taska_tenant_migrator
 USING(current_setting('app.account_offboarding_read',true)='on');

CREATE POLICY account_offboarding_lock ON taska.tenants FOR UPDATE TO taska_tenant_migrator
 USING(current_setting('app.account_offboarding_read',true)='on') WITH CHECK(false);

CREATE FUNCTION taska.account_admission_closed(p_user uuid) RETURNS boolean
 LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
 SELECT EXISTS(SELECT 1 FROM taska.account_offboarding WHERE user_id=p_user AND state IN ('ADMISSION_CLOSED','REMOVING_MEMBERSHIPS','COMPLETED'))
$fn$;

-- All writers call before tenant locks. hash collisions only add serialization.
CREATE FUNCTION taska.lock_account_admission(p_users uuid[],p_require_open boolean) RETURNS void
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE u uuid;
BEGIN
 IF p_users IS NULL OR cardinality(p_users)<1 OR cardinality(p_users)>10
    OR array_position(p_users,NULL) IS NOT NULL THEN
  RAISE EXCEPTION 'Invalid account guard' USING ERRCODE='22023';
 END IF;
 FOR u IN SELECT DISTINCT x FROM unnest(p_users) AS x ORDER BY x LOOP
  PERFORM pg_advisory_xact_lock(hashtextextended('account-admission:'||u::text,0));
 END LOOP;
 IF p_require_open AND EXISTS(SELECT 1 FROM taska.account_offboarding WHERE user_id=ANY(p_users) AND state IN ('ADMISSION_CLOSED','REMOVING_MEMBERSHIPS','COMPLETED')) THEN
  RAISE EXCEPTION 'ACCOUNT_DELETING' USING ERRCODE='P0001';
 END IF;
END
$fn$;

CREATE FUNCTION taska.account_deletion_prerequisites(p_user uuid) RETURNS jsonb
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE result jsonb;
BEGIN
 IF p_user IS NULL OR NULLIF(current_setting('app.account_deletion_actor',true),'')::uuid IS DISTINCT FROM p_user THEN
  RAISE EXCEPTION 'Invalid account deletion scope' USING ERRCODE='42501';
 END IF;
 PERFORM set_config('app.account_offboarding_read','on',true);
 WITH owned AS (
  SELECT t.id,t.name,t.lifecycle FROM taska.tenants t
  WHERE t.owner_id=p_user AND t.lifecycle NOT IN ('OWNER_CANCELLED','DELETED')
 ), last_admin AS (
  SELECT t.id,t.name FROM taska.tenant_memberships m JOIN taska.tenants t ON t.id=m.tenant_id
  WHERE m.user_id=p_user AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
    AND t.lifecycle NOT IN ('OWNER_CANCELLED','DELETED')
    AND NOT EXISTS(SELECT 1 FROM taska.tenant_memberships a
     WHERE a.tenant_id=m.tenant_id AND a.user_id<>p_user AND a.role='TENANT_ADMIN'
      AND a.status='ACTIVE' AND NOT taska.account_admission_closed(a.user_id))
 ), counts AS (SELECT (SELECT count(*) FROM owned) AS owners,(SELECT count(*) FROM last_admin) AS admins)
 SELECT jsonb_build_object(
  'allowed',owners=0 AND admins=0 AND NOT taska.account_admission_closed(p_user),
  'policyReady',true,'ownedTenantCount',owners::text,'lastAdminTenantCount',admins::text,
  'hasMore',owners>1000 OR admins>1000,
  'ownedTenantIds',COALESCE((SELECT jsonb_agg(id ORDER BY id) FROM (SELECT id FROM owned ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'lastAdminTenantIds',COALESCE((SELECT jsonb_agg(id ORDER BY id) FROM (SELECT id FROM last_admin ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'ownedTenants',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'name',name,'lifecycle',lifecycle,
   'resolutions',CASE WHEN lifecycle='DELETING' THEN jsonb_build_array('WAIT_FOR_DELETION')
    WHEN lifecycle IN ('PROVISIONING','AWAITING_PAYMENT','AUTO_CLOSED') THEN jsonb_build_array('CANCEL_CREATION')
    ELSE jsonb_build_array('TRANSFER','DELETE') END) ORDER BY id)
   FROM (SELECT * FROM owned ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'lastAdminTenants',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'name',name) ORDER BY id)
   FROM (SELECT * FROM last_admin ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'reason',CASE WHEN owners>0 THEN 'OWNER_MEMBERSHIP_PROTECTED' WHEN admins>0 THEN 'LAST_ADMIN'
   WHEN taska.account_admission_closed(p_user) THEN 'ACCOUNT_DELETING' ELSE '' END
 ) INTO result FROM counts;
 PERFORM set_config('app.account_offboarding_read','',true);
 RETURN result;
END
$fn$;

CREATE FUNCTION taska.close_account_admission(p_user uuid,p_operation uuid) RETURNS jsonb
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE existing uuid; result jsonb; t uuid; current_fence bigint; current_version bigint;
BEGIN
 IF p_operation IS NULL OR NULLIF(current_setting('app.account_deletion_actor',true),'')::uuid IS DISTINCT FROM p_user THEN
  RAISE EXCEPTION 'Invalid account deletion scope' USING ERRCODE='42501';
 END IF;
 PERFORM taska.lock_account_admission(ARRAY[p_user],false);
 SELECT operation_id INTO existing FROM taska.account_offboarding WHERE user_id=p_user AND state IN ('ADMISSION_CLOSED','REMOVING_MEMBERSHIPS','COMPLETED');
 IF existing IS NOT NULL THEN
  IF existing<>p_operation THEN RAISE EXCEPTION 'ACCOUNT_DELETING' USING ERRCODE='P0001'; END IF;
 END IF;
 PERFORM set_config('app.account_offboarding_read','on',true);
 -- Writers guard p_user first, so this universe cannot grow while it is locked.
 FOR t IN SELECT id FROM taska.tenants WHERE owner_id=p_user OR id IN
  (SELECT tenant_id FROM taska.tenant_memberships WHERE user_id=p_user AND status<>'REMOVED') ORDER BY id LOOP
  PERFORM 1 FROM taska.tenants WHERE id=t FOR UPDATE;
 END LOOP;
 result:=taska.account_deletion_prerequisites(p_user);
 IF existing IS NOT NULL AND result->>'reason'='ACCOUNT_DELETING' THEN
  result:=jsonb_set(jsonb_set(result,'{allowed}','true'::jsonb),'{reason}','""'::jsonb);
 END IF;
 IF existing IS NULL AND (result->>'allowed')::boolean THEN
  INSERT INTO taska.account_offboarding(user_id,operation_id,state) VALUES(p_user,p_operation,'ADMISSION_CLOSED')
   ON CONFLICT(user_id) DO UPDATE SET operation_id=excluded.operation_id,state='ADMISSION_CLOSED',
    fence=account_offboarding.fence+1,version=account_offboarding.version+1,started_at=clock_timestamp(),completed_at=NULL,updated_at=clock_timestamp()
   WHERE account_offboarding.state IN ('CHECKING','CANCELLED');
 END IF;
 IF (result->>'allowed')::boolean THEN
  SELECT fence,version INTO current_fence,current_version FROM taska.account_offboarding WHERE user_id=p_user AND operation_id=p_operation;
  result:=result||jsonb_build_object('offboardingFence',current_fence::text,'offboardingVersion',current_version::text);
 END IF;
 PERFORM set_config('app.account_offboarding_read','',true);
 RETURN result;
END
$fn$;

CREATE FUNCTION taska.release_account_admission(p_user uuid,p_operation uuid) RETURNS void
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
BEGIN
 IF p_operation IS NULL OR NULLIF(current_setting('app.account_deletion_actor',true),'')::uuid IS DISTINCT FROM p_user THEN
  RAISE EXCEPTION 'Invalid account deletion scope' USING ERRCODE='42501';
 END IF;
 PERFORM taska.lock_account_admission(ARRAY[p_user],false);
 UPDATE taska.account_offboarding SET state='CANCELLED',version=version+1,completed_at=clock_timestamp(),updated_at=clock_timestamp() WHERE user_id=p_user AND operation_id=p_operation AND state='ADMISSION_CLOSED';
END
$fn$;

REVOKE ALL ON FUNCTION taska.account_admission_closed(uuid),taska.lock_account_admission(uuid[],boolean),
 taska.account_deletion_prerequisites(uuid),taska.close_account_admission(uuid,uuid),taska.release_account_admission(uuid,uuid)
 FROM PUBLIC,taska_tenant_admin,taska_tenant_job,taska_tenant_dispatcher;
GRANT EXECUTE ON FUNCTION taska.account_admission_closed(uuid),taska.lock_account_admission(uuid[],boolean),
 taska.account_deletion_prerequisites(uuid),taska.close_account_admission(uuid,uuid),taska.release_account_admission(uuid,uuid)
 TO taska_tenant_app;
