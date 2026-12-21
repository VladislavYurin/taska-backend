"""TAS-558, TAS-563 и TAS-602: чтение и отзыв подключений на собственном OAuth Server."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from account_profile_e2e import AccountProfileLocal
from tenant_oauth_consent_e2e import TenantOAuthConsentLocal, consent_store
from tenant_rename_e2e import TenantRenameLocal


class ConnectedAppsRevokeLocal(TenantOAuthConsentLocal):
    global_client = AccountProfileLocal.global_client
    global_scopes = ['tenants:select', 'tenants:create', 'account:read', 'account:write']

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest', ['WEB_GLOBAL'],
                  self.global_scopes, mode='NONE')
        for method, scope in (('ListConnectedApps', 'account:read'),
                              ('RevokeConnectedApp', 'account:write'),
                              ('RevokeConnectedAppWithoutTenant', 'account:write')):
            self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/' + method,
                      method[0].lower() + method[1:], ['WEB_GLOBAL'], [scope], mode='NONE')
        self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/RevokeConnectedApp',
                  'revokeConnectedApp', ['WEB_TENANT'], ['read', 'write'])
        self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/RevokeConnectedAppWithoutTenant',
                  'revokeConnectedAppWithoutTenant', ['WEB_TENANT'], ['read', 'write'])
        self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AuthSessionService/CreateTenantSession',
                  'createTenantSession', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/ListConnectedApps',
                  'listConnectedApps', ['WEB_TENANT'], ['read', 'write'])
        self.edge('api-gateway', 'auth-service', 'ru.taska.auth.v1.PersonalAccessTokenService/ListPersonalAccessTokens',
                  'listPersonalAccessTokens', ['WEB_TENANT'], ['read', 'write'])
        self.refresh()

    def grant(self, actor, app, tenant=None):
        binding = ("'%s','%s',1" % (uuid.uuid4(), tenant)) if tenant else 'NULL,NULL,NULL'
        self.sql('oauth_db', """
            INSERT INTO oauth2_authorization (
              id, registered_client_id, principal_name, authorization_grant_type, authorized_scopes,
              authorization_code_issued_at, access_token_value, access_token_issued_at,
              access_token_expires_at, integration_grant_id, tenant_id, grant_version)
            VALUES ('%s','%s','%s','authorization_code','read',now(),'%s',now(),now()+interval '1 hour',%s);
            """ % (uuid.uuid4(), app, actor, uuid.uuid4(), binding))

    def personal_token(self, actor, name):
        token_id = uuid.uuid4()
        # Метаданные сохранены в БД фикстуры. Секрет для входа в сценарии не нужен.
        self.sql('auth_db', """
            INSERT INTO taska.personal_access_tokens
              (id, user_id, name, token_prefix, token_hash, scopes, created_at, expires_at)
            VALUES ('%s','%s','%s','fixture', '%s', ARRAY['read'], now(), now()+interval '1 hour');
            """ % (token_id, actor, name, uuid.uuid4().hex + uuid.uuid4().hex))
        return str(token_id)

    def check_personal_lists(self, access_token, token_id, app_pairs):
        selected = e.Http(self.state['origin'], access_token)
        tokens = selected.expect('GET', '/api/v1/users/me/access-tokens', 200).json()
        e.require([row['id'] for row in tokens['items']] == [token_id],
                  'Личный список токенов не совпал с записями владельца')
        apps = selected.expect('GET', '/api/v1/users/me/connected-apps', 200).json()
        e.require(apps['available'] is True, 'OAuth Server не доступен для проверки списка')
        found = [(row['appId'], row.get('tenantId')) for row in apps['items']]
        e.require(len(found) == len(app_pairs) and set(found) == set(app_pairs),
                  'Личный список подключений не совпал с записями владельца')

    def check_selected_owner_isolation(self, actor, foreign, first, second, app, other_app):
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % actor)
        self.sql('tenant_db', """
            INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
            VALUES ('%s','%s','MEMBER','ACTIVE');
            """ % (first, foreign))
        public = e.Http(self.state['origin'])
        fixtures = (
            (actor, other_app, None, 'ADMIN_EMAIL_MFA', 'Owner fixture'),
            (foreign, app, second, 'PASSWORD', 'Member fixture'),
        )
        for owner, app_id, previous_tenant, assurance, token_name in fixtures:
            self.grant(owner, app_id, first)
            token_id = self.personal_token(owner, token_name)
            expected_apps = [(app_id, first), (app_id, previous_tenant)]
            web = TenantRenameLocal.web_client(self, owner, assurance=assurance)
            selection = web.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': first},
                                   {'Idempotency-Key': str(uuid.uuid4())}).json()
            admin = assurance == 'ADMIN_EMAIL_MFA'
            e.require(selection['administrative'] == admin, 'Выдана сессия другого вида')
            self.check_personal_lists(selection['accessToken'], token_id, expected_apps)
            refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                                      {'refreshToken': selection['refreshToken']},
                                      {'Idempotency-Key': str(uuid.uuid4())}).json()
            e.require(refreshed['administrative'] == admin, 'Refresh изменил вид сессии')
            self.check_personal_lists(refreshed['accessToken'], token_id, expected_apps)
            if admin:
                selected_admin_access = refreshed['accessToken']
                actor_token_id = token_id

        self.grant(foreign, other_app, first)
        selected = e.Http(self.state['origin'], selected_admin_access)
        base = '/api/v1/users/me/connected-apps/' + other_app
        selected.expect('DELETE', base + '?tenantId=' + first, 204)
        selected.expect('DELETE', base + '?tenantId=' + first, 204)
        self.check_personal_lists(selected_admin_access, actor_token_id, [(other_app, None)])
        selected.expect('DELETE', base + '/without-tenant', 204)
        self.check_personal_lists(selected_admin_access, actor_token_id, [])
        e.require(self.sql('oauth_db', "SELECT count(*) FROM oauth2_authorization WHERE "
                           "registered_client_id='%s' AND principal_name='%s';"
                           % (other_app, foreign)).strip() == '1',
                  'Отзыв из выбранной сессии изменил чужое подключение')

    def scenarios(self):
        actor, tenants = self.seed()
        (first, first_company), (second, _) = tenants
        foreign, app, other_app, departed = (str(uuid.uuid4()) for _ in range(4))
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES"
                 "('%s','foreign-apps@harness.invalid','Foreign owner','ACTIVE','USER');" % foreign)
        self.sql('tenant_db', """
            BEGIN;
            INSERT INTO taska.tenants (
              id, name, owner_id, lifecycle, creation_kind, plan_version_id,
              creation_actor_id, creation_request_hash, creation_operation_id)
            SELECT '%s','Former company','%s','ACTIVE','FREE',plan_version_id,
                   '%s',decode('00','hex'),'%s' FROM taska.tenants WHERE id='%s';
            INSERT INTO taska.tenant_memberships (tenant_id,user_id,role,status)
            VALUES ('%s','%s','TENANT_ADMIN','ACTIVE'),('%s','%s','MEMBER','REMOVED');
            COMMIT;
            """ % (departed, foreign, foreign, uuid.uuid4(), first, departed, foreign, departed, actor))
        for app_id in (app, other_app):
            self.sql('oauth_db', """
                INSERT INTO oauth2_registered_client (
                  id,client_id,client_name,client_authentication_methods,authorization_grant_types,
                  redirect_uris,scopes,client_settings,token_settings)
                VALUES ('%s','%s','Owned app','none','authorization_code',
                        'https://app.owned.invalid/oauth/callback','read','{}','{}');
                """ % (app_id, app_id))
        for tenant in (None, first, second, departed):
            self.grant(actor, app, tenant)
        self.grant(actor, other_app)
        self.grant(foreign, app, second)
        self.sql('oauth_db', "INSERT INTO oauth2_authorization_consent VALUES ('%s','%s','SCOPE_read');"
                 % (app, actor))

        owner = self.global_client(actor)
        other = self.global_client(foreign)
        base = '/api/v1/users/me/connected-apps'
        path = base + '/' + app
        t.wait_protected_read(owner, base, 200)

        def connections(client):
            result = client.expect('GET', base, 200).json()
            e.require(result['available'] is True, 'OAuth Server не доступен для проверки списка')
            return {(row['appId'], row.get('tenantId')) for row in result['items']}

        def consent():
            return self.sql('oauth_db', "SELECT count(*) FROM oauth2_authorization_consent"
                            " WHERE registered_client_id='%s' AND principal_name='%s';" % (app, actor)).strip()

        expected = {(app, None), (app, first), (app, second), (app, departed), (other_app, None)}
        e.require(connections(owner) == expected, 'Owned connections did not include all scopes')
        full_global = TenantRenameLocal.web_client(self, actor, global_scopes=self.global_scopes)
        e.require(connections(full_global) == expected,
                  'Глобальная сессия с полным набором областей не видит своих подключений')
        without_read = TenantRenameLocal.web_client(
            self, actor, global_scopes=[scope for scope in self.global_scopes if scope != 'account:read'])
        without_read.expect('GET', base, 403)
        owner.expect('DELETE', path + '/without-tenant', 204)
        owner.expect('DELETE', path + '/without-tenant', 204)
        expected.remove((app, None))
        e.require(connections(owner) == expected and connections(other) == {(app, second)}
                  and consent() == '1', 'Global revoke changed the tenant connections, consent, or another owner')

        first_company.expect('DELETE', path + '?tenantId=' + second, 204)
        first_company.expect('DELETE', path + '?tenantId=' + second, 204)
        expected.remove((app, second))
        e.require(connections(owner) == expected and connections(other) == {(app, second)}
                  and consent() == '1', 'Cross-tenant revoke changed another scope, consent, or another owner')
        other.expect('DELETE', path + '?tenantId=' + first, 204)
        e.require(connections(owner) == expected, 'Another account revoked the owner connection')

        owner.expect('DELETE', path + '?tenantId=' + departed, 204)
        expected.remove((app, departed))
        e.require(connections(owner) == expected and consent() == '1',
                  'Global session failed to revoke only a connection after membership removal')

        owner.expect('DELETE', path, 204)
        e.require(connections(owner) == {(other_app, None)} and connections(other) == {(app, second)}
                  and consent() == '0', 'Legacy all-scope revoke changed its contract')
        self.check_selected_owner_isolation(actor, foreign, first, second, app, other_app)
        return {'globalReadWithFullScopes': 'PASS', 'globalReadWithoutAccountReadDenied': 'PASS',
                'withoutTenantOnly': 'PASS', 'crossTenantOwnerRevoke': 'PASS',
                'removedMembershipRevoke': 'PASS', 'ownerIsolation': 'PASS', 'allScopes': 'PASS',
                'nonEmptySelectedOwnerIsolationAfterRefresh': 'PASS',
                'selectedOwnerRevocationWithAndWithoutTenant': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='connected-apps-revoke',
           local_cls=ConnectedAppsRevokeLocal, store_factory=consent_store)
