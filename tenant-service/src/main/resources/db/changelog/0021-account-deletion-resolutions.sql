SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;

CREATE OR REPLACE FUNCTION taska.account_deletion_prerequisites(p_user uuid) RETURNS jsonb
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE result jsonb;
BEGIN
 IF p_user IS NULL OR NULLIF(current_setting('app.account_deletion_actor',true),'')::uuid IS DISTINCT FROM p_user THEN
  RAISE EXCEPTION 'Invalid account deletion scope' USING ERRCODE='42501';
 END IF;
 PERFORM set_config('app.account_offboarding_read','on',true);
 WITH owned AS (
  SELECT t.id,t.name,t.lifecycle,t.creation_kind,t.first_payment_fact_id FROM taska.tenants t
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
  'ownedTenantCount',owners::text,'lastAdminTenantCount',admins::text,
  'hasMore',owners>1000 OR admins>1000,
  'ownedTenantIds',COALESCE((SELECT jsonb_agg(id ORDER BY id) FROM (SELECT id FROM owned ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'lastAdminTenantIds',COALESCE((SELECT jsonb_agg(id ORDER BY id) FROM (SELECT id FROM last_admin ORDER BY id LIMIT 1000) s),'[]'::jsonb),
  'ownedTenants',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',id,'name',name,'lifecycle',lifecycle,
   'resolutions',CASE WHEN lifecycle='DELETING' THEN jsonb_build_array('WAIT_FOR_DELETION')
    WHEN lifecycle='PROVISIONING' THEN '[]'::jsonb
    WHEN lifecycle IN ('AWAITING_PAYMENT','AUTO_CLOSED') THEN CASE WHEN creation_kind='PAID' AND first_payment_fact_id IS NULL THEN jsonb_build_array('CANCEL_CREATION') ELSE '[]'::jsonb END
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

