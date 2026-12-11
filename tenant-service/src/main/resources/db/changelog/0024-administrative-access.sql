SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;
CREATE POLICY tenant_admin_catalog_guard ON taska.tenants FOR SELECT TO taska_tenant_migrator
 USING (NULLIF(current_setting('app.tenant_admin_catalog_actor',true),'') IS NOT NULL);
CREATE POLICY tenant_admin_catalog_restrictions_guard ON taska.tenant_restrictions FOR SELECT TO taska_tenant_migrator
 USING (NULLIF(current_setting('app.tenant_admin_catalog_actor',true),'') IS NOT NULL);
CREATE TABLE taska.administrative_catalog_audit (
 id uuid PRIMARY KEY, actor_id uuid NOT NULL, action text NOT NULL,
 result text NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON taska.administrative_catalog_audit FROM PUBLIC;




CREATE FUNCTION taska.list_tenants_for_administrator(
  p_actor uuid,
  p_after_created_at timestamptz,
  p_after_tenant_id uuid,
  p_limit integer
)
RETURNS TABLE (
  id uuid,
  name varchar(128),
  owner_id uuid,
  lifecycle text,
  created_at timestamptz,
  version bigint,
  owner_version bigint,
  plan_version_id uuid,
  creation_operation_id uuid,
  creation_kind text,
  creation_closure_reason text,
  creation_closed_at timestamptz,
  creation_deadline_at timestamptz,
  pending_first_payment boolean,
  actor_membership_role text,
  actor_membership_status text,
  actor_membership_version bigint,
  independent_restrictions text[],
  restriction_version bigint
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path=pg_catalog
AS $function$
DECLARE
  context_actor uuid;
BEGIN
  context_actor := NULLIF(current_setting('app.actor_id',true),'')::uuid;
  IF p_actor IS NULL OR context_actor IS DISTINCT FROM p_actor
     OR p_limit IS NULL OR p_limit < 1 OR p_limit > 101
     OR ((p_after_created_at IS NULL) <> (p_after_tenant_id IS NULL)) THEN
    RAISE EXCEPTION 'Invalid tenant list scope' USING ERRCODE='42501';
  END IF;

  PERFORM set_config('app.tenant_admin_catalog_actor',p_actor::text,true);
  RETURN QUERY
    SELECT t.id,t.name,t.owner_id,t.lifecycle,t.created_at,t.version,t.owner_version,
      t.plan_version_id,t.creation_operation_id,t.creation_kind,t.creation_closure_reason,
      t.creation_closed_at,t.creation_deadline_at,
      (t.creation_kind='PAID' AND t.first_payment_fact_id IS NULL),
      NULL::text,NULL::text,NULL::bigint,
      ARRAY(SELECT r.kind FROM taska.tenant_restrictions r WHERE r.tenant_id=t.id AND r.active ORDER BY r.kind,r.source_id),
      t.restriction_version
    FROM taska.tenants AS t
    WHERE t.lifecycle<>'DELETED'
      AND (p_after_created_at IS NULL OR
        (t.created_at,t.id)>(p_after_created_at,p_after_tenant_id))
    ORDER BY t.created_at,t.id
    LIMIT p_limit;
  INSERT INTO taska.administrative_catalog_audit(id,actor_id,action,result)
    VALUES(gen_random_uuid(),p_actor,'listAdministrativeTenants','SUCCEEDED');
  PERFORM set_config('app.tenant_admin_catalog_actor','',true);
END
$function$;

REVOKE ALL ON FUNCTION taska.list_tenants_for_administrator(uuid,timestamptz,uuid,integer)
  FROM PUBLIC,taska_tenant_admin,taska_tenant_job,taska_tenant_dispatcher;
GRANT EXECUTE ON FUNCTION taska.list_tenants_for_administrator(uuid,timestamptz,uuid,integer)
  TO taska_tenant_app;


CREATE TABLE taska.administrative_request_audit (
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL, actor_id uuid NOT NULL,
 action text NOT NULL, request_id text NOT NULL, result text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE taska.administrative_request_audit ENABLE ROW LEVEL SECURITY;
ALTER TABLE taska.administrative_request_audit FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_guard ON taska.administrative_request_audit
 USING(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid)
 WITH CHECK(tenant_id=NULLIF(current_setting('app.tenant_id',true),'')::uuid);
GRANT INSERT,SELECT ON taska.administrative_request_audit TO taska_tenant_app;
