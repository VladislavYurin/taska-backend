"""TAS-499. Isolated PostgreSQL, mTLS gateway, auth, tenant and admin services."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from admin_read_scope_e2e import AdminReadLocal


class AdminIntegrationLocal(AdminReadLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['tenants:select', 'account:read', 'account:write'], mode='NONE')
        for action in ('listAdminIntegrationGrants', 'createAdminIntegrationGrant',
                       'replaceAdminIntegrationGrant', 'revokeAdminIntegrationGrant'):
            self.edge('api-gateway', 'auth-service',
                      'ru.taska.b2b.v1.AdminIntegrationGrantService/' + action[0].upper() + action[1:], action,
                      ['WEB_GLOBAL'], ['account:read' if action.startswith('list') else 'account:write'], mode='NONE')
        for mode in ('BOUND', 'NONE'):
            scopes = ['read', 'write'] if mode == 'BOUND' else ['read', 'write', 'accounts:manage']
            self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                      ['ADMIN_PAT', 'ADMIN_OAUTH'], scopes, mode=mode)
            for method in ('ListTableRows', 'GetTableRowById', 'GetCatalog'):
                self.edge('api-gateway', 'admin-service', 'ru.taska.admin.v1.AdminService/' + method,
                          method[:1].lower() + method[1:], ['ADMIN_PAT', 'ADMIN_OAUTH'], ['read', 'write'], mode=mode)
        self.refresh()

    def scenarios(self):
        _, clients = self.seed()
        (first, ordinary), (second, _) = clients
        self.sql('project_db', f"""
            INSERT INTO taska.projects(tenant_id,name) VALUES ('{first}','first'), ('{second}','second');
            """)
        actor = self.user('admin-grants@harness.invalid', 'GLOBAL_ADMIN')
        web = ['tenants:select', 'account:read', 'account:write']
        admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA', global_scopes=web)
        password = self.web_client(actor, global_scopes=web)
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        root = '/api/v1/admin/integration-grants'
        key = {'Idempotency-Key': str(uuid.uuid4())}
        payload = {'kind': 'PAT', 'name': 'own', 'level': 'READ', 'manageGlobalAccounts': False,
                   'scope': {'kind': 'TENANT_SET', 'tenantIds': [first]}, 'expiresInDays': 1}
        for client in (password, ordinary):
            client.expect('POST', root, 403, payload, key)
        admin.expect('POST', root, 400, dict(payload, scope={'kind': 'TENANT_SET', 'tenantIds': []}), key)
        admin.expect('POST', root, 400, dict(payload, scope={'kind': 'PLATFORM', 'tenantIds': []}), key)
        granted = admin.expect('POST', root, 201, payload, key).json()
        e.require(admin.expect('POST', root, 201, payload, key).json() == granted, 'Replay diverged')
        page = admin.expect('GET', root, 200).json()
        e.require(len(page['items']) == 1 and granted['secret'] not in str(page), 'Grant listing mismatch')
        bearer = e.Http(self.state['origin'], granted['secret'])
        rows = '/api/v1/readonly/project/projects'
        result = bearer.expect('GET', rows, 200).json()
        e.require(result['pagination']['totalRows'] == 1 and result['data'][0]['tenant_id'] == first,
                  'Cross-company read or count')
        bearer.expect('GET', rows, 403, headers={'X-Tenant-Id': second})
        bearer.expect('GET', rows, 403, headers={'X-Admin-Scope': 'PLATFORM'})
        grant = root + '/' + granted['grant']['id']
        headers = {'If-Match': '"1"', 'Idempotency-Key': str(uuid.uuid4())}
        maximum = dict(payload, scope={'kind': 'PLATFORM'}, level='MODIFY', manageGlobalAccounts=True)
        bearer.expect('PUT', grant, 403, maximum, headers)
        changed = admin.expect('PUT', grant, 200, maximum, headers).json()
        e.require(changed['version'] == '2', 'Grant generation did not advance')
        bearer.expect('GET', '/api/v1/readonly/catalog', 200)
        bearer.expect('POST', root, 403, maximum, {'Idempotency-Key': str(uuid.uuid4())})
        bearer.expect('PUT', grant, 403, maximum, {'If-Match': '"2"', 'Idempotency-Key': str(uuid.uuid4())})
        admin.expect('DELETE', grant, 204, headers={'If-Match': '"2"', 'Idempotency-Key': str(uuid.uuid4())})
        e.require(bearer.request('GET', rows).status in (401, 403), 'Revoked PAT admitted')
        return {'webMfaOnly': 'PASS', 'idempotentIssuance': 'PASS', 'targetAndCount': 'PASS',
                'cannotSelfExpand': 'PASS', 'versionAndRevocation': 'PASS',
                'scope': 'Owned fixtures. No shared environment. OAuth covered by separate protocol tests.'}


if __name__ == '__main__':
    t.main(scenario='admin-integration-grant', local_cls=AdminIntegrationLocal)
