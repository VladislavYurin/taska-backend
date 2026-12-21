"""TAS-345 и TAS-602: доступ глобального администратора через native REST."""
import json
import uuid
import e2e as e
import trusted_rpc_e2e as t
from tenant_management_e2e import TenantManagementLocal

class GlobalAdminAccessLocal(TenantManagementLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('auth-service', 'tenant-service',
            'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
            'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('api-gateway', 'tenant-service',
            'ru.taska.b2b.v1.TenantService/ListAdministrativeTenants',
            'listAdministrativeTenants', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        self.edge('api-gateway', 'auth-service',
            'ru.taska.auth.v1.PersonalAccessTokenService/ListPersonalAccessTokens',
            'listPersonalAccessTokens', ['WEB_TENANT'], ['read', 'write'])
        self.edge('api-gateway', 'auth-service',
            'ru.taska.oauth.v1.ConnectedAppsService/ListConnectedApps',
            'listConnectedApps', ['WEB_TENANT'], ['read', 'write'])
        self.refresh()

    def board_reads(self, client, project_path):
        client.expect('GET', project_path + '/context', 200)
        client.expect('GET', project_path + '/board?issueType=TASK', 200)

    def owner_reads(self, credentials, project_path, tenant):
        client = e.Http(self.state['origin'], credentials['accessToken'])
        self.board_reads(client, project_path)
        entitlement = client.expect('GET', '/api/v1/tenants/' + tenant + '/billing/entitlement', 200).json()
        e.require(entitlement['tenantId'] == tenant, 'Тариф получен для чужой компании')
        for path_suffix in ('access-tokens', 'connected-apps'):
            data = client.expect('GET', '/api/v1/users/me/' + path_suffix, 200).json()
            e.require(data['items'] == [], 'Пустой личный список содержит посторонние записи')

    def scenarios(self):
        actor, clients = self.seed()
        tenant, owner = clients[0]
        foreign, other = clients[1]
        root = '/api/v1/tenants/' + tenant
        for company, client in clients:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % company)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % company)
        admin_id = self.user('global-administrator@harness.invalid', 'GLOBAL_ADMIN')
        weak = self.web_client(admin_id)
        admin = self.web_client(admin_id, assurance='ADMIN_EMAIL_MFA')
        ordinary = self.web_client(actor)
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        ordinary.expect('GET', '/api/v1/admin/tenants', 403)
        weak.expect('GET', '/api/v1/admin/tenants', 403)
        catalog = admin.expect('GET', '/api/v1/admin/tenants?limit=1', 200).json()
        e.require(len(catalog['items']) == 1 and catalog.get('nextCursor'), 'Admin catalog pagination missing')
        e.require('membership' not in catalog['items'][0], 'Admin catalog fabricated membership')
        weak.expect('POST', '/api/v1/auth/tenant-sessions', 403, {'tenantId': tenant}, self.headers())
        key = self.headers()
        selected = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, key).json()
        replay = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, key).json()
        e.require(selected['administrative'] and self.same_session_receipt(selected, replay), 'Administrative selection/replay failed')
        current = e.Http(self.state['origin'], selected['accessToken'])
        current.timeout = 60
        current.expect('GET', root, 200)
        current.expect('GET', root + '/members', 200)
        current.expect('GET', root + '/billing/entitlement', 403)
        e.require(owner.expect('GET', root + '/billing/entitlement', 200).json()['tenantId'] == tenant,
                  'Чтение тарифа обычным владельцем изменилось')
        e.require(current.request('GET', '/api/v1/tenants/' + foreign + '/members').status in (401,403), 'Selected target escaped')
        e.require(current.request('GET', root, headers={'X-Tenant-Id': foreign}).status in (401,403), 'Header switched target')
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,created_by,reason_code,created_at) VALUES('%s','OWNER_PAUSE','00000000-0000-4000-8000-000000000001',true,1,'%s','OWNER_PAUSE',now());" % (tenant, actor))
        # Business bypass must preserve the actual financial snapshot and restriction rows.
        financial = self.sql('billing_db', "SELECT jsonb_agg(to_jsonb(s) ORDER BY tenant_id)::text FROM taska.subscriptions s;").strip()
        create_key = {'Idempotency-Key': str(uuid.uuid4())}
        payload = {'projectKey': 'ADM', 'name': 'Administrative project'}
        project = current.expect('POST', '/api/v1/projects', 201, payload, create_key).json()['id']
        e.require(current.expect('POST', '/api/v1/projects', 201, payload, create_key).json()['id'] == project, 'Project replay duplicated')
        path = '/api/v1/projects/' + project
        current.expect('GET', path, 200)
        self.ready_workflow(current, project)
        self.board_reads(current, path)
        outsider_id = self.user('admin-project-outsider@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (foreign, outsider_id))
        outsider, _ = self.member_client(foreign, outsider_id, 1)
        e.require(outsider.request('GET', path + '/context').status in (403, 404),
                  'Пользователь другой компании прочитал контекст')
        current.expect('POST', '/api/v1/projects', 201,
            {'projectKey': 'OVER', 'name': 'Honest over-quota usage'},
            {'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.sql('tenant_db', "SELECT used||'/'||reserved FROM taska.quota_counters WHERE tenant_id='%s' AND resource='PROJECT';" % tenant).strip() == '2/0', 'Administrative bypass hid usage or leaked reservation')
        quotas = current.expect('GET', root + '/quotas', 200).json()
        project_quota = next(q for q in quotas['quotas'] if q['kind'] == 'PROJECT')
        e.require(int(project_quota['used']) > int(project_quota['limit']), 'Over-quota usage was not reported honestly')
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,created_by,reason_code,created_at) VALUES('%s','PLATFORM_BLOCK','00000000-0000-4000-8000-000000000002',true,1,'%s','PLATFORM_BLOCK',now());" % (tenant, actor))
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) SELECT key,2,value_type,'false'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions WHERE key IN ('PROJECT_CREATION','WORKFLOW_CONFIGURATION','ISSUE_TYPE_CONFIGURATION','READ_WHILE_RESTRICTED');" % actor)
        current.expect('PATCH', path, 200, {'name': 'Current admin bypasses disabled flags'})
        current.expect('GET', path + '/workflows', 200)
        owner.expect('GET', path, 403)
        task = current.expect('POST', path + '/issues', 201,
            {'issueType': 'TASK', 'summary': 'Admin without membership', 'description': 'Owned administrative fixture', 'priority': 'MEDIUM'},
            {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
        current.expect('GET', '/api/v1/issues/' + task, 200)
        current.expect('GET', root + '/quotas', 200)
        current.expect('GET', root + '/capabilities', 200)
        member = self.user('admin-target-member@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        listed = current.expect('GET', root + '/members', 200).json()
        membership = next(m for m in listed['items'] if m['userId'] == member)
        current.expect('PATCH', root + '/members/' + member + '/role', 200,
            {'role':'TENANT_ADMIN'}, self.headers(membership['version']))
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_memberships WHERE user_id='%s';" % admin_id).strip() == '0', 'Admin was enrolled as member')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_members WHERE tenant_id='%s' AND user_id='%s';" % (tenant, admin_id)).strip() == '0', 'Administrative creation minted a project role')
        e.require(self.sql('billing_db', "SELECT jsonb_agg(to_jsonb(s) ORDER BY tenant_id)::text FROM taska.subscriptions s;").strip() == financial, 'Business bypass fabricated finance')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_restrictions WHERE tenant_id='%s' AND active;" % tenant).strip() == '2', 'Bypass removed blocking reason')
        e.require(int(self.sql('tenant_db', "SELECT count(*) FROM taska.administrative_request_audit WHERE tenant_id='%s' AND actor_id='%s' AND result='SUCCEEDED';" % (tenant, admin_id)).strip()) > 0, 'Tenant request audit lost the real actor')
        e.require(int(self.sql('tenant_db', "SELECT count(*) FROM taska.administrative_request_audit WHERE tenant_id='%s' AND actor_id='%s' AND action='getTenantCapabilities' AND result='SUCCEEDED';" % (tenant, admin_id)).strip()) > 0, 'Capabilities audit did not inherit the verified context')
        e.require(int(self.sql('project_db', "SELECT count(*) FROM taska.project_authorization_audit WHERE actor_id='%s';" % admin_id).strip()) > 0, 'Actual admin project audit missing')
        public = e.Http(self.state['origin'])
        refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
            {'refreshToken': selected['refreshToken']}, self.headers()).json()
        e.require(refreshed['administrative'], 'Refresh lost administrative session identity')
        refreshed_admin = e.Http(self.state['origin'], refreshed['accessToken'])
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, admin_id))
        refreshed_admin.expect('GET', root + '/billing/entitlement', 200)
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, admin_id))
        refreshed_admin.expect('GET', root + '/billing/entitlement', 403)
        self.board_reads(refreshed_admin, path)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % admin_id)
        e.require(current.request('GET', path).status in (401,403), 'Revoked global role retained access')
        e.require(public.request('POST', '/api/v1/auth/web-sessions/refresh',
            {'refreshToken': refreshed['refreshToken']}, self.headers()).status in (401,403),
            'Revoked global role retained administrative refresh')
        admin.expect('GET', '/api/v1/admin/tenants', 403)
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % actor)
        own_admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        own_selection = own_admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                         {'tenantId': tenant}, self.headers()).json()
        e.require(own_selection['administrative'], 'Владелец потерял административный канал')
        self.owner_reads(own_selection, path, tenant)
        own_selected = e.Http(self.state['origin'], own_selection['accessToken'])
        for path_suffix in ('access-tokens', 'connected-apps'):
            refused = own_selected.request('GET', '/api/v1/users/me/' + path_suffix, headers={'X-Tenant-Id': foreign})
            e.require(refused.status in (401, 403), 'Подмена компании не закрыла личный список')
        own_refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                                      {'refreshToken': own_selection['refreshToken']}, self.headers()).json()
        self.owner_reads(own_refreshed, path, tenant)
        return {'currentRoleMfaAndSelectedTarget':'PASS', 'nonMemberProjectIssueWorkflow':'PASS',
            'membershipAndQuotaReads':'PASS', 'honestFinanceRestrictionsAndAudit':'PASS',
            'administrativeBoardAndOwnerReads':'PASS', 'administrativeSessionMembershipRevocation':'PASS',
            'scope':'Owned fixture sessions; actual MFA delivery/enrollment is covered by TAS-481.'}

if __name__ == '__main__':
    t.main(scenario='global-admin-access', local_cls=GlobalAdminAccessLocal)
