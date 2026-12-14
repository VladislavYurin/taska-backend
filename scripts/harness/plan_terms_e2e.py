"""TAS-483: owned plan notices over mTLS, REST, PostgreSQL and private SMTP.

The live notice proves the future clock. A separate historical-receipt fixture
proves due application without pretending to wait thirty days. No shared rollout.
"""
import uuid
from datetime import datetime
import e2e as e
import trusted_rpc_e2e as t
from password_recovery_e2e import PasswordRecoveryLocal


class PlanTermsLocal(PasswordRecoveryLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'api-gateway':
            props['taska.rpc.trust.billing-port'] = '9090'

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name in ('billing-service', 'tenant-service'):
            if '127.0.0.1::9090' not in service.setdefault('ports', []):
                service['ports'].append('127.0.0.1::9090')

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for purpose in ('BILLING_PLAN_TERMS', 'outbox'):
            for method, action, mode in (('Run', 'runPlanTerms', 'NONE'),
                                         ('RunTenant', 'runTenantPlanTerms', 'BOUND')):
                self.edge('billing-service', 'billing-service', 'ru.taska.b2b.v1.PlanTermsService/' + method,
                          action, ['SERVICE'], ['billing:terms'], purpose, mode)
            self.edge('notification-service', 'tenant-service', 'ru.taska.b2b.v1.PlanTermsOwnerService/GetOwner',
                      'getPlanTermsOwner', ['SERVICE'], ['notifications:owner'], purpose)
        self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/GetSubscription',
                  'getSubscription', ['WEB_TENANT'], ['read'])
        self.edge('billing-service', 'tenant-service', 'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.refresh()

    def terms(self, tenant=None, **params):
        return self.probe('termsRunTenant' if tenant else 'termsRun', 'billing-service',
                          targetService='billing-service', purpose=params.pop('purpose', 'BILLING_PLAN_TERMS'),
                          **({'tenant': tenant} if tenant else {}), **params)

    def scenarios(self):
        report = super().scenarios()
        tenant = self.notification_fixture['tenant_b']
        owner = self.sql('tenant_db', "SELECT owner_id FROM taska.tenants WHERE id='%s';" % tenant).strip()
        client, _ = self.member_client(tenant, owner, 1)
        path = '/api/v1/tenants/' + tenant + '/billing/subscription'
        current = client.expect('GET', path, 200).json()
        e.require('announcedTerms' not in current and current['currentTerms']['version'] == '1', 'Unexpected initial terms')
        self.probe('termsOwner', 'notification-service', tenant=tenant, user=owner,
                   targetService='tenant-service', purpose='BILLING_PLAN_TERMS')
        self.probe('termsOwner', 'notification-service', tenant=tenant, user=owner,
                   targetService='tenant-service', purpose='outbox', expectedStatus='PERMISSION_DENIED')
        next_plan = str(uuid.uuid4())
        self.sql('billing_db', "UPDATE taska.subscriptions SET created_at=now()-interval '1 day' WHERE tenant_id='%s';INSERT INTO taska.catalog_plan_versions SELECT (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','%s','version',2,'max_projects',1,'published_at',now()))).* FROM taska.catalog_plan_versions p WHERE p.id='00000000-0000-8000-8000-000000000001';" % (tenant, next_plan))
        before = self.sql('billing_db', "SELECT version FROM taska.subscriptions WHERE tenant_id='%s';" % tenant).strip()
        self.terms(tenant, purpose='outbox', expectedStatus='PERMISSION_DENIED')
        e.require(self.sql('billing_db', "SELECT version FROM taska.subscriptions WHERE tenant_id='%s';" % tenant).strip() == before, 'Wrong purpose changed subscription')
        self.terms(tenant)
        announced = client.expect('GET', path, 200).json()
        notice = announced['announcedTerms']
        e.require(notice['source'] == 'CATALOG_NOTICE', 'Catalog notice source missing')
        e.require(self.sql('notification_db', "SELECT notification_type FROM taska.notifications WHERE tenant_id='%s' AND source_event_id='%s';" % (tenant,notice['id'])).strip() == 'PLAN_TERMS_NOTICE', 'Dedicated inbox kind missing')
        e.require(notice['plan']['id'] == next_plan and announced['planVersionId'] == current['planVersionId'], 'Announcement applied early')
        clock = datetime.fromisoformat(notice['inboxCreatedAt'].replace('Z', '+00:00'))
        effective = datetime.fromisoformat(notice['effectiveAt'].replace('Z', '+00:00'))
        e.require((effective-clock).total_seconds() == 30*86400, 'Warning did not start at durable inbox')
        self.terms(tenant)
        self.terms()
        e.require(client.expect('GET', path, 200).json()['announcedTerms'] == notice, 'Retry changed receipt or date')
        other, _ = self.member_client(tenant, self.notification_fixture['recipient'], 1)
        other.expect('GET', path, 403)
        client.expect('GET', '/api/v1/tenants/' + self.notification_fixture['tenant_a'] + '/billing/subscription', 403)
        report['signedPlanTermsOwnerWorkerAndRestBoundary'] = 'PASS'
        control = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        control.expect('POST', '/', 200, {'fail': 1})
        self.run_worker(tenant)
        delivery = self.sql('notification_db', "SELECT id||'|'||status FROM taska.notification_delivery_requests WHERE tenant_id='%s' AND source_event_id='%s';" % (tenant, notice['id'])).strip().split('|')
        e.require(delivery[1] == 'ACCEPTED', 'Mandatory SMTP failure was not retryable')
        self.sql('notification_db', "UPDATE taska.notification_delivery_requests SET next_attempt_at=now()-interval '1 second' WHERE id='%s';" % delivery[0])
        self.run_worker(tenant)
        e.require(self.sql('notification_db', "SELECT status FROM taska.notification_delivery_requests WHERE id='%s';" % delivery[0]).strip() == 'DELIVERED', 'Mandatory email did not complete')
        e.require(client.expect('GET', path, 200).json()['announcedTerms'] == notice, 'SMTP retry moved clock')
        attempts = control.expect('GET', '/', 200).json()['attempts']
        e.require(len(attempts) >= 2 and all(m['htmlAlternative'] for m in attempts[-2:]),
                  'Missing HTML on mandatory billing delivery')
        report['mandatoryInboxClockAndEmailRetry'] = 'PASS'
        report.update(self.historical(owner))
        return report


    def historical(self, actor):
        # A separate, internally consistent historical catalog/subscription/receipt timeline.
        # This is an owned fixture, not evidence that thirty real days elapsed in this run.
        historical = str(uuid.uuid4())
        old, new, event, inbox, project, issue = [str(uuid.uuid4()) for _ in range(6)]
        self.sql('tenant_db', "BEGIN;INSERT INTO taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id) VALUES('%s','Owned historical terms','%s','ACTIVE','FREE','%s','%s',decode('00','hex'),'%s');INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','TENANT_ADMIN','ACTIVE');COMMIT;" % (historical,actor,old,actor,str(uuid.uuid4()),historical,actor))
        history_client, _ = self.member_client(historical,actor,1)
        self.sql('billing_db', "INSERT INTO taska.catalog_plans SELECT (jsonb_populate_record(NULL::taska.catalog_plans,to_jsonb(p)||jsonb_build_object('plan_code','TERMS_HISTORY'))).* FROM taska.catalog_plans p WHERE plan_code=(SELECT plan_code FROM taska.catalog_plan_versions WHERE id='00000000-0000-8000-8000-000000000001');INSERT INTO taska.catalog_plan_versions SELECT (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','%s','plan_code','TERMS_HISTORY','version',1,'created_at',now()-interval '90 days','published_at',now()-interval '90 days'))).* FROM taska.catalog_plan_versions p WHERE p.id='00000000-0000-8000-8000-000000000001';INSERT INTO taska.catalog_plan_versions SELECT (jsonb_populate_record(NULL::taska.catalog_plan_versions,to_jsonb(p)||jsonb_build_object('id','%s','version',2,'max_projects',1,'max_tasks_per_project',1,'created_at',now()-interval '40 days','published_at',now()-interval '40 days'))).* FROM taska.catalog_plan_versions p WHERE p.id='%s';INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode,created_at) SELECT '%s',id,to_jsonb(p),'FREE',now()-interval '60 days' FROM taska.catalog_plan_versions p WHERE id='%s';INSERT INTO taska.change_notices(id,tenant_id,new_plan_version_id,previous_plan_version_id,warning_seconds,mandatory_inbox_id,inbox_created_at,effective_at,state) VALUES('%s','%s','%s','%s',2592000,'%s',now()-interval '35 days',now()-interval '5 days','NOTICE_CREATED');" % (old,new,old,historical,old,event,historical,new,old,inbox))
        self.sql('tenant_db', "INSERT INTO taska.quota_counters(tenant_id,resource,scope_id,used) VALUES('%s','PROJECT','%s',2);" % (historical,historical))
        self.sql('issue_db', "INSERT INTO taska.project_counters(tenant_id,project_id,next_issue_number,lifetime_created) VALUES('%s','%s',10,9);" % (historical,project))
        self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by,admission_state) VALUES('%s','%s','TERMS','Owned historical project','%s','OPEN');INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','ADMIN','%s',1);" % (historical,project,actor,historical,project,actor,actor))
        self.sql('issue_db', "INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) VALUES('%s','%s','%s',1,'TERMS-1','TASK','Retained after lower limit','TODO','MEDIUM','%s');" % (historical,issue,project,actor))
        content = self.sql('issue_db', "SELECT row_to_json(i) FROM taska.issues i WHERE tenant_id='%s' AND id='%s';" % (historical,issue)).strip()
        counters = self.sql('issue_db', "SELECT row_to_json(c) FROM taska.project_counters c WHERE tenant_id='%s';" % historical).strip()
        # Scheduler is disabled: this authorized read must apply the due receipt itself.
        applied = history_client.expect('GET','/api/v1/tenants/' + historical + '/billing/subscription',200).json()
        e.require(applied['planVersionId'] == new and any(q['kind'] == 'TASK_LIFETIME' and q.get('limit') == '1' for q in applied['currentTerms']['limits']), 'Due historical receipt did not apply terms')
        self.terms(historical)
        e.require(self.sql('billing_db', "SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s' AND event_type='SubscriptionPlanTermsChanged';" % historical).strip() == '1', 'Due replay repeated transition')
        denied = history_client.expect('PATCH','/api/v1/issues/' + issue,403,{'summary':'Denied after notice'}, {'If-Match':'1','Idempotency-Key':str(uuid.uuid4())}).json()
        e.require(self.sql('issue_db', "SELECT row_to_json(i) FROM taska.issues i WHERE tenant_id='%s' AND id='%s';" % (historical,issue)).strip() == content, 'Read-only refusal changed retained content')
        e.require(denied.get('details',{}).get('code') == 'READ_ONLY', 'Lower limits did not enter READ_ONLY')
        e.require(self.sql('issue_db', "SELECT row_to_json(c) FROM taska.project_counters c WHERE tenant_id='%s';" % historical).strip() == counters, 'Applying terms reset lifetime usage')
        e.require(self.sql('tenant_db', "SELECT used FROM taska.quota_counters WHERE tenant_id='%s' AND resource='PROJECT';" % historical).strip() == '2', 'Denied write changed usage')
        return {'historicalReceiptApplyReadOnlyAndLifetimePreservation':'PASS'}

if __name__ == '__main__':
    t.main(description=__doc__, scenario='plan-terms', local_cls=PlanTermsLocal)
