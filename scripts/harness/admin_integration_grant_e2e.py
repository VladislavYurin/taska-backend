"""TAS-499. Isolated PostgreSQL, mTLS gateway, auth, tenant and admin services."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from admin_read_scope_e2e import AdminReadLocal


class AdminIntegrationLocal(AdminReadLocal):
    def grant_state(self, actor):
        return self.sql('auth_db', """
            SELECT jsonb_build_array(
              (SELECT jsonb_agg(jsonb_build_array(g.id,g.version,g.expires_at,g.revoked_at,
                g.scope_type,g.access_level,g.permissions,d.name,d.oauth_client_id,d.issued_auth_version,
                ARRAY(SELECT tenant_id FROM taska.integration_grant_tenants WHERE grant_id=g.id ORDER BY tenant_id))
                ORDER BY g.id) FROM taska.integration_grants g JOIN taska.admin_integration_details d
                ON d.grant_id=g.id WHERE g.user_id='%s'),
              (SELECT count(*) FROM taska.admin_grant_receipts WHERE actor_id='%s'),
              (SELECT count(*) FROM taska.admin_grant_audit WHERE actor_id='%s'));
            """ % (actor, actor, actor)).strip()

    @staticmethod
    def problem(response, code, field=None):
        data = response.json()
        e.require(data['code'] == code and data['status'] == response.status,
                  'Administrative grant Problem contract mismatch')
        if field:
            e.require(any(v['field'] == field for v in data.get('violations', [])),
                      'Administrative grant field violation missing')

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
        t.wait_protected_read(admin, root, 200, timeout=120)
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
        e.require(page['items'][0]['active'] is True and 'oauthClientId' not in page['items'][0],
                  'New PAT metadata mismatch')
        before = self.grant_state(actor)
        oauth = dict(payload, kind='OAUTH', oauthClientId='https://owned.invalid/oauth-client')
        for invalid_client in ('', ' whitespace ', 'x' * 301):
            self.problem(admin.expect('POST', root, 400, dict(oauth, oauthClientId=invalid_client),
                {'Idempotency-Key': str(uuid.uuid4())}), 'VALIDATION_FAILED', 'oauthClientId')
        for missing_field, body in (('name', {k: v for k, v in payload.items() if k != 'name'}),
                                    ('oauthClientId', {k: v for k, v in oauth.items() if k != 'oauthClientId'})):
            refusal = admin.expect('POST', root, 400, body,
                                   {'Idempotency-Key': str(uuid.uuid4())})
            self.problem(refusal, 'VALIDATION_FAILED', missing_field)
            e.require(any(v['field'] == missing_field and v['code'] == 'REQUIRED'
                          for v in refusal.json()['violations']), 'Required field classified incorrectly')
        e.require(self.grant_state(actor) == before, 'Invalid client changed grant, receipt or audit')
        oauth_grant = admin.expect('POST', root, 201, oauth,
                                   {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(oauth_grant['grant']['oauthClientId'] == oauth['oauthClientId']
                  and oauth_grant['grant']['active'] is True and not oauth_grant.get('secret'),
                  'OAuth public client metadata or secret mismatch')
        bearer = e.Http(self.state['origin'], granted['secret'])
        rows = '/api/v1/readonly/project/projects'
        result = bearer.expect('GET', rows, 200).json()
        e.require(result['pagination']['totalRows'] == 1 and result['data'][0]['tenant_id'] == first,
                  'Cross-company read or count')
        bearer.expect('GET', rows, 403, headers={'X-Tenant-Id': second})
        bearer.expect('GET', rows, 403, headers={'X-Admin-Scope': 'PLATFORM'})
        grant = root + '/' + granted['grant']['id']
        before = self.grant_state(actor)
        for method in ('PUT', 'DELETE'):
            self.problem(admin.expect(method, grant, 428, payload if method == 'PUT' else None,
                {'Idempotency-Key': str(uuid.uuid4())}), 'VERSION_CONFLICT')
        for invalid_version in ('"0"', '"01"', '"9999999999999999999"'):
            self.problem(admin.expect('PUT', grant, 400, payload,
                {'If-Match': invalid_version, 'Idempotency-Key': str(uuid.uuid4())}),
                'VALIDATION_FAILED', 'If-Match')
        e.require(self.grant_state(actor) == before, 'Invalid precondition changed persisted grant state')
        headers = {'If-Match': '"1"', 'Idempotency-Key': str(uuid.uuid4())}
        maximum = dict(payload, scope={'kind': 'PLATFORM'}, level='MODIFY', manageGlobalAccounts=True)
        bearer.expect('PUT', grant, 403, maximum, headers)
        changed = admin.expect('PUT', grant, 200, maximum, headers).json()
        e.require(changed['version'] == '2', 'Grant generation did not advance')
        before = self.grant_state(actor)
        self.problem(admin.expect('PUT', grant, 412, maximum,
            {'If-Match': '"1"', 'Idempotency-Key': str(uuid.uuid4())}), 'VERSION_CONFLICT')
        e.require(self.grant_state(actor) == before, 'Stale precondition changed persisted grant state')
        bearer.expect('GET', '/api/v1/readonly/catalog', 200)
        bearer.expect('POST', root, 403, maximum, {'Idempotency-Key': str(uuid.uuid4())})
        bearer.expect('PUT', grant, 403, maximum, {'If-Match': '"2"', 'Idempotency-Key': str(uuid.uuid4())})
        admin.expect('DELETE', grant, 204, headers={'If-Match': '"2"', 'Idempotency-Key': str(uuid.uuid4())})
        e.require(bearer.request('GET', rows).status in (401, 403), 'Revoked PAT admitted')
        listed = {item['id']: item for item in admin.expect('GET', root, 200).json()['items']}
        e.require(listed[granted['grant']['id']]['active'] is False
                  and listed[granted['grant']['id']]['revoked'] is True, 'Revoked metadata mismatch')
        self.sql('auth_db', "UPDATE taska.users SET auth_version=2 WHERE id='%s';" % actor)
        e.require(admin.request('GET', root).status in (401, 403), 'Old web generation admitted')
        fresh = self.web_client(actor, assurance='ADMIN_EMAIL_MFA', global_scopes=web, generation=2)
        listed = {item['id']: item for item in fresh.expect('GET', root, 200).json()['items']}
        old = listed[oauth_grant['grant']['id']]
        e.require(old['active'] is False and old['revoked'] is False
                  and old['oauthClientId'] == oauth['oauthClientId'], 'Generation loss hidden in metadata')
        before = self.grant_state(actor)
        fresh.expect('PUT', root + '/' + old['id'], 403, oauth,
                     {'If-Match': '"1"', 'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.grant_state(actor) == before, 'Old grant reactivated or failure left partial state')
        new = fresh.expect('POST', root, 201, payload,
                           {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(new['grant']['active'] is True, 'New generation cannot issue an active grant')
        e.Http(self.state['origin'], new['secret']).expect('GET', rows, 200)
        return {'webMfaOnly': 'PASS', 'idempotentIssuance': 'PASS', 'targetAndCount': 'PASS',
                'cannotSelfExpand': 'PASS', 'versionAndRevocation': 'PASS',
                'problemPreconditionsAndFieldViolations': 'PASS', 'publicOAuthClientMetadata': 'PASS',
                'generationInvalidationVisible': 'PASS', 'failedMutationsPreserveState': 'PASS',
                'scope': 'Owned fixtures. No shared environment. OAuth covered by separate protocol tests.'}


if __name__ == '__main__':
    t.main(scenario='admin-integration-grant', local_cls=AdminIntegrationLocal)
