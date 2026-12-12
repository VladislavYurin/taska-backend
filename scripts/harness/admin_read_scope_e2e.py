"""TAS-346. Native REST through signed gRPC, live MFA session validation and forced PostgreSQL RLS."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_rename_e2e import TenantRenameLocal


class AdminReadLocal(TenantRenameLocal):
    modules = TenantRenameLocal.modules + ('admin-service',)

    def configure_service(self, name, env, props):
        if name == 'admin-service':
            for key in ('auth', 'admin', 'notification', 'workflow', 'project', 'issue'):
                prefix = 'ADMIN_RO_' + key.upper() + '_R2DBC_'
                env[prefix + 'URL'] = 'r2dbc:postgresql://database:5432/' + key + '_db'
                if key in ('project', 'issue'):
                    env[prefix + 'USERNAME'] = 'reader_' + key
                    env[prefix + 'PASSWORD'] = self.password
            props['admin.outbox.max-problematic-list-size'] = '1'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.sql('postgres', 'CREATE DATABASE admin_db;')
        self.edge('auth-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['read'], mode='NONE')
        self.edge('api-gateway', 'auth-service',
                  'ru.taska.b2b.v1.AuthSessionService/CreateTenantSession', 'createTenantSession',
                  ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        for method in ('GetCatalog', 'ListTableRows', 'GetTableRowById', 'GetProblematicOutboxEventsSummary'):
            for kind, mode, scopes in (('WEB_GLOBAL', 'NONE', ['read']), ('WEB_TENANT', 'BOUND', ['read', 'write'])):
                self.edge('api-gateway', 'admin-service', 'ru.taska.admin.v1.AdminService/' + method,
                          method[:1].lower() + method[1:], [kind], scopes, mode=mode)
        # Separate, disposable service databases. The project fixture intentionally includes
        # an unknown column and a private outbox message which must never reach the API.
        for service in ('project', 'issue'):
            self.sql(service + '_db', """
                CREATE ROLE reader_%s LOGIN NOINHERIT PASSWORD '%s';
                CREATE TABLE taska.outbox_events (
                    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant_id uuid NOT NULL,
                    aggregate_type text DEFAULT 'project', aggregate_id uuid DEFAULT gen_random_uuid(),
                    event_type text DEFAULT 'owned', status text DEFAULT 'FAILED', created_at timestamptz DEFAULT now(),
                    published_at timestamptz, attempts integer DEFAULT 1, processing_started_at timestamptz,
                    request_id text, payload jsonb DEFAULT '{"token":"fixture-only"}', last_error_message text DEFAULT 'private');
                """ % (service, self.password))
            tables = ['outbox_events']
            if service == 'project':
                self.sql('project_db', """CREATE TABLE taska.projects (
                    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant_id uuid NOT NULL, name text, token text);""")
                tables.append('projects')
            for table in tables:
                self.sql(service + '_db', f"""
                    GRANT USAGE ON SCHEMA taska TO reader_{service};
                    GRANT SELECT ON taska.{table} TO reader_{service};
                    ALTER TABLE taska.{table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE taska.{table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY tenant_guard ON taska.{table} TO reader_{service}
                        USING (tenant_id=NULLIF(current_setting('app.tenant_id', true),'')::uuid);
                    """)
        self.refresh()

    def scenarios(self):
        _, clients = self.seed()
        (first, ordinary), (second, _) = clients
        other = str(uuid.uuid4())
        self.sql('project_db', f"""
            INSERT INTO taska.projects(tenant_id,name) VALUES ('{first}','same'), ('{first}','same');
            INSERT INTO taska.projects VALUES ('{other}','{second}','foreign','fixture-only');
            INSERT INTO taska.outbox_events(tenant_id) VALUES ('{first}'), ('{second}'), ('{second}');
            """)
        actor = self.user('admin-read@harness.invalid', 'GLOBAL_ADMIN')
        admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        root = '/api/v1/readonly/'
        catalog = root + 'catalog'
        platform = {'X-Admin-Scope': 'PLATFORM'}
        ordinary.expect('GET', catalog, 403)
        admin.expect('GET', catalog, 403)
        allowed = admin.expect('GET', catalog, 200, headers=platform).json()
        e.require([s['name'] for s in allowed['services']] == ['auth'], 'Unexpected platform catalog')
        e.require('secret_hash' not in str(allowed), 'Credential metadata disclosed')
        admin.expect('GET', root + 'auth/credentials?sort=secret_hash', 400, headers=platform)
        selected = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                {'tenantId': first}, {'Idempotency-Key': str(uuid.uuid4())}).json()
        current = e.Http(self.state['origin'], selected['accessToken'])
        current.expect('GET', catalog, 403, headers=platform)
        tables = current.expect('GET', catalog, 200).json()
        e.require({s['name'] for s in tables['services']} == {'project', 'issue'}, 'Wrong target catalog')
        current.expect('GET', root + 'auth/users', 403)
        projects = root + 'project/projects'
        current.expect('GET', projects + '?sort=token', 400)
        rows = current.expect('GET', projects + '?pageSize=1&sort=name', 200).json()
        e.require(rows['pagination']['totalRows'] == 2 and len(rows['data']) == 1, 'Invalid target page')
        record = current.expect('GET', projects + '/' + rows['data'][0]['id'], 200).json()['data']
        e.require(record['tenant_id'] == first and 'token' not in record, 'Unexpected row projection')
        current.expect('GET', projects + '/' + other, 404)
        filtered = current.expect('GET', projects + '?tenant_id.equals=' + second, 200).json()
        e.require(filtered['pagination']['totalRows'] == 0, 'Foreign rows contributed to totals')
        result = current.expect('GET', root + 'outbox/problematic-summary', 200).json()
        e.require(not result['notAllShown'] and len(result['events']) == 1
                  and 'fixture-only' not in str(result) and 'private' not in str(result)
                  and sum(c['failedCount'] for c in result['counts']) == 1, 'Summary escaped target')
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % actor)
        e.require(current.request('GET', projects).status in (401, 403), 'Removed role retained access')
        return {'platformAndSelectedSession': 'PASS', 'rowFilterCountRls': 'PASS', 'outboxSummary': 'PASS',
                'scope': 'Owned MFA session fixture and two service table fixtures. No shared environment.'}


if __name__ == '__main__':
    t.main(scenario='admin-read-scope', local_cls=AdminReadLocal)
