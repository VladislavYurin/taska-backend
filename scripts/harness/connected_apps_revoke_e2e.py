"""TAS-558: отзыв подключений через Gateway, Auth и собственный OAuth Server."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from account_profile_e2e import AccountProfileLocal
from tenant_oauth_consent_e2e import TenantOAuthConsentLocal, consent_store


class ConnectedAppsRevokeLocal(TenantOAuthConsentLocal):
    global_client = AccountProfileLocal.global_client

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        scopes = ['account:read', 'account:write']
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], scopes, mode='NONE')
        for method in ('ListConnectedApps', 'RevokeConnectedApp', 'RevokeConnectedAppWithoutTenant'):
            self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/' + method,
                      method[0].lower() + method[1:], ['WEB_GLOBAL'], scopes, mode='NONE')
        self.edge('api-gateway', 'auth-service', 'ru.taska.oauth.v1.ConnectedAppsService/RevokeConnectedApp',
                  'revokeConnectedApp', ['WEB_TENANT'], ['read', 'write'])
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

    def scenarios(self):
        actor, tenants = self.seed()
        (first, first_company), (second, _) = tenants
        foreign, app, other_app = (str(uuid.uuid4()) for _ in range(3))
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES"
                 "('%s','foreign-apps@harness.invalid','Foreign owner','ACTIVE','USER');" % foreign)
        for app_id in (app, other_app):
            self.sql('oauth_db', """
                INSERT INTO oauth2_registered_client (
                  id,client_id,client_name,client_authentication_methods,authorization_grant_types,
                  redirect_uris,scopes,client_settings,token_settings)
                VALUES ('%s','%s','Owned app','none','authorization_code',
                        'https://app.owned.invalid/oauth/callback','read','{}','{}');
                """ % (app_id, app_id))
        for tenant in (None, first, second):
            self.grant(actor, app, tenant)
        self.grant(actor, other_app)
        self.grant(foreign, app)
        self.sql('oauth_db', "INSERT INTO oauth2_authorization_consent VALUES ('%s','%s','SCOPE_read');"
                 % (app, actor))

        owner = self.global_client(actor)
        other = self.global_client(foreign)
        base = '/api/v1/users/me/connected-apps'
        path = base + '/' + app
        t.wait_protected_read(owner, base, 200)

        def connections(client):
            return {(row['appId'], row.get('tenantId')) for row in client.expect('GET', base, 200).json()['items']}

        def consent():
            return self.sql('oauth_db', "SELECT count(*) FROM oauth2_authorization_consent"
                            " WHERE registered_client_id='%s' AND principal_name='%s';" % (app, actor)).strip()

        e.require(connections(owner) == {(app, None), (app, first), (app, second), (other_app, None)},
                  'Owned connections did not include both tenant scopes and the global scope')
        owner.expect('DELETE', path + '/without-tenant', 204)
        owner.expect('DELETE', path + '/without-tenant', 204)
        e.require(connections(owner) == {(app, first), (app, second), (other_app, None)}
                  and connections(other) == {(app, None)} and consent() == '1',
                  'Global revoke changed the tenant connections, consent, or another owner')
        first_company.expect('DELETE', path + '?tenantId=' + second, 403)
        e.require(connections(owner) == {(app, first), (app, second), (other_app, None)},
                  'Tenant mismatch changed connections')
        first_company.expect('DELETE', path + '?tenantId=' + first, 204)
        e.require(connections(owner) == {(app, second), (other_app, None)} and consent() == '1',
                  'Tenant revoke changed another scope')
        owner.expect('DELETE', path, 204)
        e.require(connections(owner) == {(other_app, None)} and connections(other) == {(app, None)}
                  and consent() == '0', 'Legacy all-scope revoke changed its contract')
        return {'withoutTenantOnly': 'PASS', 'tenantAndAllScopes': 'PASS', 'ownerIsolation': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='connected-apps-revoke',
           local_cls=ConnectedAppsRevokeLocal, store_factory=consent_store)
