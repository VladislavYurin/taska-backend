"""TAS-577. Real administrative PAT, tenant quota owners, mTLS and two owned companies."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_management_e2e import TenantManagementLocal


class AdminQuotaLocal(TenantManagementLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['JAVA_TOOL_OPTIONS'] += ' -XX:TieredStopAtLevel=1'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.'
        for action in ('createAdminIntegrationGrant', 'revokeAdminIntegrationGrant'):
            self.edge('api-gateway', 'auth-service',
                      base + 'AdminIntegrationGrantService/' + action[0].upper() + action[1:], action,
                      ['WEB_GLOBAL'], ['account:write'], mode='NONE')
        kinds = ['ADMIN_PAT', 'ADMIN_OAUTH']
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest', kinds, ['read', 'write'])
        self.edge('api-gateway', 'tenant-service', base + 'TenantService/GetTenantQuotas',
                  'getTenantQuotas', kinds, ['read'])
        self.edge('tenant-service', 'project-service', base + 'ProjectQuotaOwnerService/Inventory',
                  'projectQuotaInventory', kinds, ['read'])
        self.edge('tenant-service', 'issue-service',
                  'ru.taska.issue.attachment.v1.AttachmentAdmissionService/CheckAdmission',
                  'checkAttachmentAdmission', kinds, ['read'])
        self.refresh()

    def quota_state(self):
        return self.sql('tenant_db', """
            SELECT jsonb_build_array(
              (SELECT jsonb_agg(to_jsonb(c) ORDER BY tenant_id,resource) FROM taska.quota_counters c),
              (SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m),
              (SELECT count(*) FROM taska.quota_reservations));
        """).strip()

    def scenarios(self):
        creator, clients = self.seed()
        (first, owner), (second, other) = clients
        project = str(uuid.uuid4())
        self.sql('project_db', """
            INSERT INTO taska.projects(tenant_id,id,name,project_key,created_by) VALUES
              ('%s','%s','owned A','QAA','%s'), ('%s',gen_random_uuid(),'owned B1','QBA','%s'),
              ('%s',gen_random_uuid(),'owned B2','QBB','%s');
        """ % (first, project, creator, second, creator, second, creator))
        for company, _ in clients:
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';
            """ % company)
        a = '/api/v1/tenants/' + first + '/quotas'
        b = '/api/v1/tenants/' + second + '/quotas'
        t.wait_protected_read(owner, a, 200)
        t.wait_protected_read(other, b, 200)
        actor = self.user('admin-quota@harness.invalid', 'GLOBAL_ADMIN')
        web = self.web_client(actor, assurance='ADMIN_EMAIL_MFA',
                              global_scopes=['tenants:select', 'account:read', 'account:write'])
        t.wait_protected_read(web, '/api/v1/tenants', 200)
        grants = '/api/v1/admin/integration-grants'
        payload = {'kind': 'PAT', 'name': 'owned', 'level': 'READ', 'manageGlobalAccounts': False,
                   'scope': {'kind': 'TENANT_SET', 'tenantIds': [first]}, 'expiresInDays': 1}
        issued = web.expect('POST', grants, 201, payload, self.headers()).json()
        client = e.Http(self.state['origin'], issued['secret'])
        aggregate = client.expect('GET', a, 200).json()
        e.require(aggregate['tenantId'] == first
                  and {q['kind'] for q in aggregate['quotas']} == {'SEAT', 'PROJECT', 'STORAGE_BYTES'}
                  and [str(q['used']) for q in aggregate['quotas'] if q['kind'] == 'PROJECT'] == ['1']
                  and all('projectId' not in q for q in aggregate['quotas']) and project not in str(aggregate),
                  'Wrong administrative quota projection')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_memberships WHERE user_id='%s';"
                           % actor).strip() == '0', 'Administrative read created membership')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.administrative_request_audit "
                           "WHERE tenant_id='%s' AND actor_id='%s' AND action='getTenantQuotas' "
                           "AND result='SUCCEEDED';" % (first, actor)).strip() == '1', 'Missing actor audit')
        before = self.quota_state()
        client.expect('GET', b, 403)
        client.expect('GET', a, 403, headers={'X-Tenant-Id': second})
        client.expect('GET', '/api/v1/tenants/%s/projects/%s/task-quota' % (first, project), 403)
        web.expect('DELETE', grants + '/' + issued['grant']['id'], 204, headers=self.headers(1))
        e.require(client.request('GET', a).status in (401, 403), 'Revoked PAT admitted')
        e.require(self.quota_state() == before, 'Rejected quota request changed state')
        check = other.expect('GET', b, 200).json()
        e.require([str(q['used']) for q in check['quotas'] if q['kind'] == 'PROJECT'] == ['2'],
                  'Second company quota changed')
        return {'adminPatQuota': 'PASS', 'foreignAndHeader': 'PASS', 'revoked': 'PASS',
                'noProjectData': 'PASS', 'noMembership': 'PASS', 'unchangedAfterDenial': 'PASS',
                'scope': 'Isolated services with a seeded completed MFA session. OAuth tested separately.'}


if __name__ == '__main__':
    t.main(scenario='admin-quota-read', local_cls=AdminQuotaLocal)
