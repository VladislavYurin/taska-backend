"""Owned tenant PATs for TAS-578. The returned secrets must stay in the private client fixture."""
import uuid

import e2e as e
import trusted_rpc_e2e as t


class NativeMcpTokens:
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props['taska.b2b.tenant-tokens.enabled'] = 'true'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'auth-service',
                  'ru.taska.b2b.v1.TenantPersonalTokenService/CreateTenantPersonalToken',
                  'createTenantPersonalToken', ['WEB_TENANT'], ['write'])
        for method, action in (('ListPersonalAccessTokens', 'listPersonalAccessTokens'),
                               ('RevokePersonalAccessToken', 'revokePersonalAccessToken')):
            self.edge('api-gateway', 'auth-service', 'ru.taska.auth.v1.PersonalAccessTokenService/' + method,
                      action, ['WEB_TENANT'], ['read', 'write'])
        self.edge('auth-service', 'tenant-service',
                  'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        self.edge('auth-service', 'billing-service',
                  'ru.taska.b2b.v1.EntitlementService/GetEntitlementSnapshot',
                  'getEntitlementSnapshot', ['SERVICE'], ['read'], 'billing')
        self.edge('auth-service', 'billing-service',
                  'ru.taska.b2b.v1.BillingService/ReadReferencedPlanVersion',
                  'readReferencedPlanVersion', ['SERVICE'], ['read', 'catalog:read'], 'billing', 'NONE')
        self.refresh()

    def prepare_mcp_tokens(self, actor, clients):
        (a, first), (b, second) = clients
        e.require(a != b, 'MCP requires two distinct companies')
        # Open both gates in this run's fresh database before filling any capability cache.
        self.sql('tenant_db', """
            INSERT INTO taska.platform_configuration_versions
              (key,version,value_type,value,effective_at,changed_by,created_at)
            SELECT key,2,value_type,'true'::jsonb,now(),'%s',now()
            FROM taska.platform_configuration_definitions WHERE key IN ('FREE_PERSONAL_API_TOKENS','FREE_MCP');
        """ % actor)
        capabilities = '/api/v1/tenants/%s/capabilities'
        for tenant, client in clients:
            client.timeout = 60
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';
            """ % tenant)
            # Прогреваем только чтение; выдача PAT ниже не получает автоматических повторов.
            t.wait_protected_read(client, capabilities % tenant, 200, timeout=120)

        path = '/api/v1/account/tenant-tokens'
        owned = '/api/v1/users/me/access-tokens'

        def key():
            return {'Idempotency-Key': str(uuid.uuid4())}

        def body(tenant, name, scope):
            return {'tenantId': tenant, 'name': 'MCP ' + name, 'scopes': [scope], 'expiresInDays': 1}

        def issue(tenant, client, name, scope):
            response = client.expect('POST', path, 201, body(tenant, name, scope), key())
            e.require('no-store' in (response.header('Cache-Control') or ''), 'PAT receipt may be cached')
            value = response.json()
            metadata = value['metadata']
            e.require(metadata['tenantId'] == tenant and set(metadata['scopes']) == {'read', scope},
                      'Wrong tenant PAT binding or scopes')
            return str(uuid.UUID(metadata['id'])), value['secret']

        before = first.expect('GET', owned, 200).json()['items']
        first.expect('POST', path, 403, body(b, 'foreign', 'write'), key())
        e.require(first.expect('GET', owned, 200).json()['items'] == before,
                  'Foreign request issued a token')
        expired_id, expired = issue(a, first, 'expired', 'read')
        # Time travel only the disposable token. The live grant must not mask PAT expiration.
        updated = self.sql('auth_db', """
            UPDATE taska.personal_access_tokens SET created_at=now()-interval '1 day',
              expires_at=now()-interval '1 minute'
            WHERE id='%s' AND user_id='%s' AND revoked_at IS NULL RETURNING id;
        """ % (expired_id, actor)).strip()
        e.require(updated == expired_id, 'Expected one owned expired PAT')
        revoked_id, revoked = issue(a, first, 'revoked', 'read')
        first.expect('DELETE', owned + '/' + revoked_id, 204)
        for invalid in (expired, revoked):
            e.require(e.Http(self.state['origin'], invalid).request('GET', capabilities % a).status in (401, 403),
                      'Expired or revoked PAT was accepted')

        _, read = issue(a, first, 'read', 'read')
        write_id, write = issue(a, first, 'write', 'write')
        _, other = issue(b, second, 'other', 'write')
        reader = e.Http(self.state['origin'], read)
        reader.expect('GET', capabilities % a, 200)
        reader.expect('GET', capabilities % b, 403)
        reader.expect('POST', path, 403, body(a, 'escalation', 'write'), key())
        return {'sessionA': first.token, 'sessionB': second.token, 'tenantA': a, 'tenantB': b,
                'read': read, 'write': write, 'other': other, 'expired': expired, 'revoked': revoked,
                'writeId': write_id}
