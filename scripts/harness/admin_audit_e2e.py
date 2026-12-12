"""TAS-350. Scoped retry under PostgreSQL RLS and a separate platform audit database."""
import json
import uuid

import e2e as e
import trusted_rpc_e2e as t
from admin_read_scope_e2e import AdminReadLocal


class AdminAuditLocal(AdminReadLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'admin-service':
            env['ADMIN_OUTBOX_WRITE_PROJECT_R2DBC_USERNAME'] = 'retry_project'
            env['ADMIN_OUTBOX_WRITE_PROJECT_R2DBC_PASSWORD'] = self.password

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.sql('project_db', f"""
            CREATE ROLE retry_project LOGIN NOINHERIT PASSWORD '{self.password}';
            GRANT USAGE ON SCHEMA taska TO retry_project;
            GRANT SELECT(id,tenant_id,status,attempts,processing_started_at),
                  UPDATE(status,last_error_message,processing_started_at)
                ON taska.outbox_events TO retry_project;
            CREATE POLICY retry_target ON taska.outbox_events TO retry_project
                USING (tenant_id=NULLIF(current_setting('app.tenant_id', true),'')::uuid);
            """)
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['write'], mode='NONE')
        self.edge('api-gateway', 'admin-service', 'ru.taska.admin.v1.AdminService/ListAuditEntries',
                  'listAuditEntries', ['WEB_GLOBAL'], ['read'], mode='NONE')
        for kind, mode, scopes in (('WEB_GLOBAL', 'NONE', ['write']), ('WEB_TENANT', 'BOUND', ['read', 'write'])):
            self.edge('api-gateway', 'admin-service', 'ru.taska.admin.v1.AdminService/RetryOutboxEvent',
                      'retryOutboxEvent', [kind], scopes, mode=mode)
        self.refresh()

    def scenarios(self):
        _, clients = self.seed()
        (first, ordinary), (second, _) = clients
        event, other = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('project_db', f"""
            INSERT INTO taska.outbox_events(id,tenant_id) VALUES ('{event}','{first}'), ('{other}','{second}');
            """)
        actor = self.user('admin-audit@harness.invalid', 'GLOBAL_ADMIN')
        admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        platform = {'X-Admin-Scope': 'PLATFORM'}
        journal = '/api/v1/readonly/audit-entries'
        selected = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                {'tenantId': first}, {'Idempotency-Key': str(uuid.uuid4())}).json()
        current = e.Http(self.state['origin'], selected['accessToken'])
        ordinary.expect('GET', journal, 403, headers=platform)
        current.expect('GET', journal, 403)
        admin.expect('GET', journal, 403)
        admin.expect('GET', journal, 200, headers=platform)
        path = '/api/v1/admin/outbox/project/'
        body = {'reason': 'private-reason'}
        ordinary.expect('POST', path + event + '/retry', 403, body)
        admin.expect('POST', path + event + '/retry', 403, body, platform)
        current.expect('POST', path + other + '/retry', 404, body)
        updated = current.expect('POST', path + event + '/retry', 200, body).json()
        e.require(updated['eventId'] == event and updated['status'] == 'NEW' and updated['attempts'] == 1,
                  'Unexpected retry receipt')
        origin = self.sql('project_db', f"""
            SELECT count(*) FROM taska.outbox_events WHERE
                (id='{event}' AND tenant_id='{first}' AND status='NEW' AND attempts=1
                  AND payload->>'token'='fixture-only') OR
                (id='{other}' AND tenant_id='{second}' AND status='FAILED');
            """).strip()
        e.require(origin == '2', 'Retry changed event identity or another tenant')
        entries = admin.expect('GET', journal + '?targetId=' + event + '&actorUserId=' + actor, 200,
                               headers=platform).json()['entries']
        e.require(len(entries) == 2 and 'private-' not in str(entries) and 'fixture-only' not in str(entries),
                  'Missing or unsafe platform audit')
        result = [json.loads(entry['newValue']) for entry in entries]
        e.require({row['result'] for row in result} == {'REQUESTED', 'SUCCEEDED'}
                  and len({row['operationId'] for row in result}) == 1
                  and all(row['tenantId'] == first for row in result), 'Broken retry audit linkage')
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % actor)
        e.require(admin.request('GET', journal, headers=platform).status in (401, 403), 'Removed role retained audit')
        return {'platformOnlyAudit': 'PASS', 'boundRetryAndRls': 'PASS', 'safeAuditPair': 'PASS',
                'scope': 'Owned MFA session fixture and local outbox rows. No production event or consumer.'}


if __name__ == '__main__':
    t.main(scenario='admin-audit', local_cls=AdminAuditLocal)
