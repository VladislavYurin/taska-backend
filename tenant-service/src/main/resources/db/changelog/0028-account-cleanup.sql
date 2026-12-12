SET LOCAL ROLE taska_tenant_migrator;
SET LOCAL search_path=pg_catalog;

ALTER TABLE taska.account_offboarding
 ADD COLUMN pending_tenant_id uuid,
 ADD COLUMN processed_tenants bigint NOT NULL DEFAULT 0 CHECK(processed_tenants>=0);

CREATE POLICY account_offboarding_invitations ON taska.tenant_invitations FOR SELECT TO taska_tenant_migrator
 USING(current_setting('app.account_offboarding_read',true)='on');

-- The admission fence freezes the universe of memberships. Never advance on a
-- missing or stale acknowledgement, even if a previous response was lost.
CREATE FUNCTION taska.next_account_cleanup(p_user uuid,p_operation uuid,p_ack uuid)
 RETURNS TABLE(company uuid,completed boolean)
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE o taska.account_offboarding%ROWTYPE; t uuid;
BEGIN
 IF p_user::text IS DISTINCT FROM current_setting('app.account_deletion_actor',true)
    OR p_user IS NULL OR p_operation IS NULL THEN
   RAISE EXCEPTION 'Invalid cleanup subject' USING ERRCODE='42501';
 END IF;
 PERFORM taska.lock_account_admission(ARRAY[p_user],false);
 SELECT * INTO o FROM taska.account_offboarding
 WHERE user_id=p_user AND operation_id=p_operation AND state IN ('ADMISSION_CLOSED','REMOVING_MEMBERSHIPS','COMPLETED')
 FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION 'Missing account fence' USING ERRCODE='42501'; END IF;
 IF o.state='COMPLETED' THEN RETURN QUERY SELECT NULL::uuid,true; RETURN; END IF;
 IF o.state='REMOVING_MEMBERSHIPS' AND o.pending_tenant_id IS NULL THEN
   RETURN QUERY SELECT NULL::uuid,false; RETURN;
 END IF;
 IF o.pending_tenant_id IS NOT NULL AND p_ack IS DISTINCT FROM o.pending_tenant_id THEN
   RETURN QUERY SELECT o.pending_tenant_id,false; RETURN;
 END IF;
 PERFORM set_config('app.account_offboarding_read','on',true);
 SELECT s.tenant_id INTO t FROM (
   SELECT m.tenant_id FROM taska.tenant_memberships m WHERE m.user_id=p_user
   UNION
   SELECT i.tenant_id FROM taska.tenant_invitations i WHERE i.inviter_id=p_user AND i.state='PENDING'
 ) s WHERE o.pending_tenant_id IS NULL OR s.tenant_id>o.pending_tenant_id
 ORDER BY s.tenant_id LIMIT 1;
 PERFORM set_config('app.account_offboarding_read','',true);
 UPDATE taska.account_offboarding SET pending_tenant_id=t,state='REMOVING_MEMBERSHIPS',
   processed_tenants=processed_tenants+CASE WHEN o.pending_tenant_id IS NULL THEN 0 ELSE 1 END,
   version=version+1,updated_at=clock_timestamp()
 WHERE user_id=p_user;
 RETURN QUERY SELECT t,false;
END $fn$;

CREATE FUNCTION taska.complete_account_cleanup(p_user uuid,p_operation uuid)
 RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
BEGIN
 IF p_user::text IS DISTINCT FROM current_setting('app.account_deletion_actor',true) THEN
   RAISE EXCEPTION 'Invalid cleanup subject' USING ERRCODE='42501';
 END IF;
 PERFORM taska.lock_account_admission(ARRAY[p_user],false);
 IF EXISTS(SELECT 1 FROM taska.account_offboarding WHERE user_id=p_user AND operation_id=p_operation AND state='COMPLETED') THEN RETURN; END IF;
 PERFORM set_config('app.account_offboarding_read','on',true);
 IF EXISTS(SELECT 1 FROM taska.tenant_memberships WHERE user_id=p_user AND status IN ('ACTIVE','SUSPENDED'))
   OR EXISTS(SELECT 1 FROM taska.tenant_invitations WHERE inviter_id=p_user AND state='PENDING')
   OR EXISTS(SELECT 1 FROM taska.free_admission_subjects WHERE owner_id=p_user)
   OR EXISTS(SELECT 1 FROM taska.free_eligibility_ledger WHERE first_user_id=p_user)
 THEN RAISE EXCEPTION 'Incomplete account cleanup' USING ERRCODE='23514'; END IF;
 PERFORM set_config('app.account_offboarding_read','',true);
 UPDATE taska.account_offboarding SET state='COMPLETED',version=version+1,
   updated_at=clock_timestamp(),completed_at=clock_timestamp()
 WHERE user_id=p_user AND operation_id=p_operation AND state='REMOVING_MEMBERSHIPS'
   AND pending_tenant_id IS NULL;
 IF NOT FOUND THEN RAISE EXCEPTION 'Missing account fence' USING ERRCODE='42501'; END IF;
END $fn$;
REVOKE ALL ON FUNCTION taska.next_account_cleanup(uuid,uuid,uuid),taska.complete_account_cleanup(uuid,uuid)
 FROM PUBLIC,taska_tenant_admin,taska_tenant_job,taska_tenant_dispatcher;
GRANT EXECUTE ON FUNCTION taska.next_account_cleanup(uuid,uuid,uuid),taska.complete_account_cleanup(uuid,uuid)
 TO taska_tenant_app;
