"""TAS-493: собственная сквозная приёмка project/workflow capabilities и учёта."""
import base64
import json
from pathlib import Path
import time
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from project_deletion_e2e import ProjectDeletionLocal
from workflow_acl_e2e import WorkflowAclLocal
from project_type_scenarios import ProjectTypeScenarios


class ProjectWorkflowCapabilitiesLocal(ProjectTypeScenarios, ProjectDeletionLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'project-service':
            props['taska.projects.type-recovery-tenants'] = ','.join(self.cleanup_tenants)
            props['taska.projects.type-recovery-interval'] = '2s'
        if name == 'auth-service':
            props['taska.b2b.tenant-tokens.enabled'] = 'true'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        kinds, scopes = ['WEB_TENANT', 'USER_PAT'], ['read', 'write']
        self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.TenantPersonalTokenService/CreateTenantPersonalToken',
                  'createTenantPersonalToken', ['WEB_TENANT'], ['write'])
        self.edge('api-gateway', 'auth-service', 'ru.taska.auth.v1.PersonalAccessTokenService/RevokePersonalAccessToken',
                  'revokePersonalAccessToken', ['WEB_TENANT'], ['read', 'write'])
        self.edge('auth-service', 'tenant-service', 'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        self.edge('auth-service', 'billing-service', 'ru.taska.b2b.v1.EntitlementService/GetEntitlementSnapshot',
                  'getEntitlementSnapshot', ['SERVICE'], ['read'], 'billing')
        self.edge('auth-service', 'billing-service', 'ru.taska.b2b.v1.BillingService/ReadReferencedPlanVersion',
                  'readReferencedPlanVersion', ['SERVICE'], ['read', 'catalog:read'], 'billing', 'NONE')
        for method, action in (('Apply', 'apply'), ('Cancel', 'cancel')):
            self.edge('project-service', 'workflow-service', 'ru.taska.registry.v1.WorkflowCreatedTypeBinding/' + method,
                      action, kinds, scopes)
        self.edge('workflow-service', 'project-service', 'ru.taska.registry.v1.ProjectIssueTypeCreationJournal/Get',
                  'get', kinds, scopes)
        self.edge('api-gateway', 'workflow-service', 'ru.taska.registry.v1.WorkflowCreatedTypeBinding/Apply', 'apply', kinds, scopes)
        for issuer in ('workflow-service', 'issue-service'):
            self.edge(issuer, 'project-service', 'ru.taska.registry.v1.IssueTypeDeletionJournal/GetIntent', 'getIntent', kinds, scopes)
        for issuer in ('project-service', 'api-gateway'):
            for method, action in (('Apply', 'apply'), ('Cancel', 'cancel')):
                self.edge(issuer, 'issue-service', 'ru.taska.registry.v1.IssueTypeIssueMigration/' + method, action, kinds, scopes)
            for method, action in (('Reserve', 'reserve'), ('Release', 'release')):
                self.edge(issuer, 'workflow-service', 'ru.taska.registry.v1.IssueTypeWorkflowReservation/' + method, action, kinds, scopes)
        self.edge('issue-service', 'workflow-service', 'ru.taska.registry.v1.IssueTypeWorkflowReservation/Get', 'get', kinds, scopes)
        self.edge('api-gateway', 'project-service', 'ru.taska.registry.v1.ProjectTypeOperations/Recover', 'recoverProjectTypeOperation', kinds, scopes)
        recovery = [('project-service', 'project-service', 'ProjectTypeOperations/Recover', 'recoverProjectTypeOperation'),
                    ('project-service', 'workflow-service', 'WorkflowCreatedTypeBinding/Cancel', 'cancel'),
                    ('workflow-service', 'project-service', 'ProjectIssueTypeCreationJournal/Get', 'get'),
                    ('project-service', 'issue-service', 'IssueTypeIssueMigration/Cancel', 'cancel'),
                    ('project-service', 'workflow-service', 'IssueTypeWorkflowReservation/Release', 'release'),
                    ('issue-service', 'project-service', 'IssueTypeDeletionJournal/GetIntent', 'getIntent'),
                    ('workflow-service', 'project-service', 'IssueTypeDeletionJournal/GetIntent', 'getIntent')]
        for issuer, audience, method, action in recovery:
            self.edge(issuer, audience, 'ru.taska.registry.v1.' + method, action, ['SERVICE'],
                      ['read', 'write', 'type:recover'], 'provisioning')
            self.snapshot['edges'][-1]['serviceIdentities'] = ['project-service']
        self.refresh()

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name in ('workflow-service', 'issue-service'):
            service.setdefault('ports', []).append('127.0.0.1::9090')

    def domain_state(self, tenant):
        # Сравниваем бизнес-данные и receipts, исключая mutable delivery metadata outbox.
        result = {}
        tables = {
            'project_db': ('projects', 'project_members', 'project_settings', 'project_issue_types',
                           'project_lifecycle_commands', 'project_authorization_audit',
                           'project_creation_operations', 'project_deletion_operations',
                           'issue_type_creations', 'issue_type_deletions', 'project_type_operations'),
            'workflow_db': ('workflows', 'statuses', 'transitions', 'validator_rules', 'workflow_bindings',
                            'workflow_authorization_audit', 'workflow_creation_receipts',
                            'issue_type_creation_workflow_receipts', 'workflow_binding_changes',
                            'type_deletion_workflow_closures', 'issue_type_move_workflow_pins'),
            'issue_db': ('issues', 'issue_history', 'project_counters', 'type_migration_receipts', 'type_migration_fences'),
        }
        for database, names in tables.items():
            for table in names:
                result[database + '/' + table] = self.sql(database,
                    "SELECT md5(coalesce(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text)::text,'')) "
                    "FROM taska.%s r WHERE tenant_id='%s';" % (table, tenant)).strip()
        for database in ('project_db', 'issue_db'):
            result[database + '/outbox'] = self.sql(database,
                "SELECT md5(coalesce(jsonb_agg(jsonb_build_array(id,aggregate_id,event_type,payload) ORDER BY id)::text,'')) "
                "FROM taska.outbox_events WHERE tenant_id='%s';" % tenant).strip()
        result['quota'] = self.sql('tenant_db',
            "SELECT coalesce(jsonb_agg(jsonb_build_array(resource,scope_id,used,reserved) ORDER BY resource,scope_id)::text,'[]') "
            "FROM taska.quota_counters WHERE tenant_id='%s';" % tenant).strip()
        for table in ('quota_reservations', 'quota_effects'):
            result[table] = self.sql('tenant_db',
                "SELECT md5(coalesce(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text)::text,'')) "
                "FROM taska.%s r WHERE tenant_id='%s';" % (table, tenant)).strip()
        return result

    def flags(self, actor, enabled):
        value = 'true' if enabled else 'false'
        self.sql('tenant_db',
            "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) "
            "SELECT d.key,(SELECT coalesce(max(v.version),0)+1 FROM taska.platform_configuration_versions v WHERE v.key=d.key),"
            "d.value_type,'%s'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions d "
            "WHERE key IN ('PROJECT_CREATION','WORKFLOW_CONFIGURATION','ISSUE_TYPE_CONFIGURATION');" % (value, actor))

    def commercial(self, tenant, client, paid):
        plan = '00000000-0000-8000-8000-000000000002' if paid else '00000000-0000-8000-8000-000000000001'
        mode = 'PAID' if paid else 'FREE'
        self.sql('billing_db',
            "UPDATE taska.subscriptions SET selected_plan_version_id=p.id,selected_terms_snapshot=to_jsonb(p),mode='%s' "
            "FROM taska.catalog_plan_versions p WHERE tenant_id='%s' AND p.id='%s';" % (mode, tenant, plan))
        t.wait_protected_read(client, '/api/v1/tenants/' + tenant + '/capabilities', 200)
        caps = self.capabilities(client, tenant)
        restrictions = self.action(caps, 'tenant.transfer_ownership')['restrictions']
        e.require(('PAYMENT_EXPIRED' in restrictions) == paid, 'Не подтверждено финансовое состояние primary')

    def project_used(self, tenant):
        return int(self.sql('tenant_db', "SELECT used FROM taska.quota_counters WHERE tenant_id='%s' AND resource='PROJECT';" % tenant).strip())

    def direct(self, client, actor, tenant, project, workflow, issue, mode, operation=None):
        encoded = client.token.split('.')[1]
        claims = json.loads(base64.urlsafe_b64decode(encoded + '=' * (-len(encoded) % 4)))
        libraries = self.material / 'capability-probe-libs'
        if not libraries.exists():
            libraries.mkdir(mode=0o700)
            with zipfile.ZipFile(self.dir / 'jars/project-service.jar') as archive:
                for entry in archive.infolist():
                    if entry.filename.startswith('BOOT-INF/lib/') and entry.filename.endswith('.jar'):
                        (libraries / Path(entry.filename).name).write_bytes(archive.read(entry))
        transition = workflow['transitions'][0]
        status = next(s['statusKey'] for s in workflow['statuses'] if s['id'] == transition['fromStatusId'])
        parameters = self.material / ('capability-' + mode + '.json')
        data = dict(material=str(self.material), actor=actor, tenant=tenant, credential=claims['sid'],
                    membershipGeneration=claims['membership_generation'],
                    project=project, workflow=workflow['id'], issue=issue, mode=mode,
                    transition=transition['id'], status=status)
        if operation is not None:
            data['operation'] = operation
        for name in ('auth', 'project', 'workflow', 'issue'):
            data[name + 'Port'] = int(self.compose('port', name + '-service', '9090').strip().rsplit(':', 1)[1])
        e.private_json(parameters, data)
        output = self.command('java', '--class-path', str(libraries / '*'),
                              str(self.root / 'scripts/harness/ProjectWorkflowCapabilitiesProbe.java'), str(parameters))
        e.require(json.loads(next(line for line in reversed(output.splitlines()) if line.startswith('{')))
                  ['directDomainGuard'] == 'PASS', 'Прямой RPC не подтверждён')

    def scenarios(self):
        actor, clients = self.seed()
        fixtures = []
        for tenant, client in clients:
            client.timeout = 60
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % tenant)
            t.wait_protected_read(client, '/api/v1/tenants/' + tenant + '/capabilities', 200)
            t.wait_protected_read(client, '/api/v1/projects/' + str(uuid.uuid4()), 404)
            project = client.expect('POST', '/api/v1/projects', 201,
                {'projectKey': 'CAP', 'name': 'Owned capabilities'}, {'Idempotency-Key': str(uuid.uuid4())}).json()
            self.ready_workflow(client, project['id'])
            fixtures.append((tenant, client, project))
        tenant, owner, project = fixtures[0]
        foreign_tenant, other, foreign = fixtures[1]
        path = '/api/v1/projects/' + project['id']
        graph = self.ready_workflow(owner, project['id'])['items'][0]['workflow']
        # FREE допускает конфигурацию по общим флагам, без отдельной платной подписки.
        created = owner.expect('POST', path + '/workflows', 201,
            WorkflowAclLocal.graph_payload('FREE graph', graph), {'X-Request-Id': str(uuid.uuid4())}).json()
        graph = created['workflow']
        type_body = {'code': 'EXTRA', 'name': 'Extra', 'color': 'blue', 'workflowId': graph['id']}
        type_key = {'X-Request-Id': str(uuid.uuid4())}
        type_result = owner.expect('POST', path + '/issue-types', 201, type_body, type_key).json()
        e.require(owner.expect('POST', path + '/issue-types', 201, type_body, type_key).json() == type_result,
                  'Повтор создания изменил тип или binding')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.issue_type_creations WHERE tenant_id='%s' AND project_id='%s' AND code='EXTRA' AND state='COMPLETED' AND binding_released;" % (tenant, project['id'])).strip() == '1',
                  'Создание не завершило собственный журнал и cleanup')
        e.require(self.sql('workflow_db', "SELECT count(*) FROM taska.issue_type_move_workflow_pins WHERE tenant_id='%s' AND project_id='%s' AND NOT released;" % (tenant, project['id'])).strip() == '0',
                  'Создание оставило активный workflow pin')
        issue = owner.expect('POST', path + '/issues', 201,
            {'issueType': 'TASK', 'summary': 'Owned transition', 'description': 'Owned fixture', 'priority': 'MEDIUM'},
            {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
        lifecycle = self.type_lifecycle(actor, tenant, owner, project, graph, issue, foreign_tenant, other, foreign)
        self.sql('project_db', "DELETE FROM taska.project_members WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';" % (tenant, project['id'], actor))
        e.require(owner.expect('GET', path, 200).json()['currentUserRole'] == 'ADMIN', 'TENANT_ADMIN потерял effective project ADMIN')
        used = self.project_used(tenant)
        current = owner.expect('GET', path, 200).json()
        archived = owner.expect('DELETE', path, 200, headers={'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"%s"' % current['version']}).json()
        e.require(self.project_used(tenant) == used, 'Архив освободил квоту проекта')
        owner.expect('POST', path + '/restore', 200, headers={'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"%s"' % archived['version']})
        members = [str(uuid.uuid4()), str(uuid.uuid4())]
        for index, member in enumerate(members):
            self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','cap-%d@harness.invalid','Owned member','ACTIVE','USER');" % (member, index))
            self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        owner.expect('POST', path + '/members', 201, {'userId': members[0], 'role': 'VIEWER'})
        self.commercial(tenant, owner, True)
        initial = self.domain_state(tenant)
        current = owner.expect('GET', path, 200).json()
        refusals = [
            ('POST', '/api/v1/projects', {'projectKey': 'DENIED', 'name': 'Denied'}, {'Idempotency-Key': str(uuid.uuid4())}),
            ('PATCH', path, {'name': 'Denied'}, {}),
            ('DELETE', path, None, {'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"%s"' % current['version']}),
            ('POST', path + '/restore', None, {'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"%s"' % current['version']}),
            ('POST', path + '/members', {'userId': members[1], 'role': 'MEMBER'}, {}),
            ('PATCH', path + '/members/' + members[0], {'role': 'MEMBER'}, {}),
            ('DELETE', path + '/members/' + members[0], None, {}),
            ('PATCH', path + '/workflows/' + graph['id'], {'name': 'Denied'}, {}),
            ('POST', path + '/issue-types', dict(type_body, code='DENIED'), {'X-Request-Id': str(uuid.uuid4())}),
            ('DELETE', path + '/issue-types/EXTRA', {'moveIssuesTo': 'BUG', 'expectedGeneration': type_result['generation']}, {'X-Request-Id': str(uuid.uuid4())}),
        ]
        for method, url, body, headers in refusals:
            problem = owner.expect(method, url, 403, body, headers).json()
            e.require(problem.get('details', {}).get('code') == 'READ_ONLY', 'Отказ потерял финансовую причину')
            e.require(self.domain_state(tenant) == initial, 'Запрещённая запись изменила данные или квоты')
        self.direct(owner, actor, tenant, project['id'], graph, issue, 'financial')
        e.require(self.domain_state(tenant) == initial, 'Прямой RPC изменил данные в READ_ONLY')
        other.expect('PATCH', '/api/v1/projects/' + foreign['id'], 200, {'name': 'Independent B'})
        self.commercial(tenant, owner, False)
        self.flags(actor, False)
        t.wait_protected_read(owner, '/api/v1/tenants/' + tenant + '/capabilities', 200)
        initial = self.domain_state(tenant)
        for method, url, body in [('PATCH', path + '/workflows/' + graph['id'], {'name': 'Disabled'}),
                                  ('POST', path + '/issue-types', dict(type_body, code='DISABLED')),
                                  ('POST', '/api/v1/projects', {'projectKey': 'DISABLED', 'name': 'Disabled'})]:
            problem = owner.expect(method, url, 403, body, {'X-Request-Id': str(uuid.uuid4()), 'Idempotency-Key': str(uuid.uuid4())}).json()
            e.require(problem.get('details', {}).get('code') == 'CAPABILITY_DISABLED', 'Отказ потерял глобальный флаг')
        self.direct(owner, actor, tenant, project['id'], graph, issue, 'flags')
        e.require(self.domain_state(tenant) == initial, 'Выключенный флаг изменил граф или счётчики')
        # Одна строка роли не является полномочием административного канала.
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % actor)
        owner.expect('PATCH', path, 403, {'name': 'No MFA'})
        e.require(self.domain_state(tenant) == initial, 'Неподтверждённый администратор изменил состояние')
        self.sql('auth_db', "UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE user_id='%s';" % actor)
        for _, client, _ in fixtures:
            self.renew_owned_access(client)
        t.wait_protected_read(owner, '/api/v1/tenants/' + tenant + '/capabilities', 200)
        owner.expect('PATCH', path + '/workflows/' + graph['id'], 200, {'name': 'Audited flag bypass'})
        owner.expect('POST', path + '/issue-types', 201, dict(type_body, code='BYPASS'), {'X-Request-Id': str(uuid.uuid4())})
        owner.expect('POST', '/api/v1/projects', 201, {'projectKey': 'BYPASS', 'name': 'Audited over quota'},
                     {'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.project_used(tenant) == used + 1, 'Bypass скрыл реальный usage')
        for database, table in [('project_db', 'project_authorization_audit'), ('workflow_db', 'workflow_authorization_audit')]:
            count = self.sql(database, "SELECT count(*) FROM taska.%s WHERE tenant_id='%s' AND actor_id='%s' AND decision->>'businessBypass'='true';" % (table, tenant, actor)).strip()
            e.require(int(count) > 0, 'Business bypass не оставил аудит владельца')
        self.flags(actor, True)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE user_id='%s';" % (actor, actor))
        self.commercial(tenant, owner, True)
        foreign_state = self.domain_state(foreign_tenant)
        current = owner.expect('GET', path, 200).json()
        before_used = self.project_used(tenant)
        url = '/api/v1/tenants/' + tenant + '/projects/' + project['id'] + '/deletion'
        body = {'confirmed': True, 'confirmedProjectKey': 'CAP'}
        headers = {'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"%s"' % current['version']}
        operation = owner.expect('POST', url, 202, body, headers).json()
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            if self.operation(owner, tenant, operation['id'])['state'] == 'SUCCEEDED':
                break
            time.sleep(2)
        else:
            raise e.Failure('Удаление проекта в READ_ONLY не завершилось')
        owner.expect('POST', url, 202, body, headers)
        e.require(self.project_used(tenant) == before_used - 1, 'Удаление/replay освободило неверный usage')
        effects = self.sql('tenant_db', "SELECT count(*) FROM taska.quota_effects WHERE tenant_id='%s' AND resource='PROJECT' AND resource_id='%s' AND effect_kind='RELEASE_USAGE';" % (tenant, project['id'])).strip()
        e.require(effects == '1', 'Освобождение usage не однократно')
        e.require(self.domain_state(foreign_tenant) == foreign_state, 'Удаление изменило компанию B')
        return dict(scenario='project-workflow-capabilities', **lifecycle, financialRestRefusals='PASS',
                    directRpcGuards='PASS', refusalStatePreservation='PASS', tenantIsolation='PASS',
                    implicitTenantAdmin='PASS', freeConfiguration='PASS', flagsAndExistingGraph='PASS',
                    adminMfaAndAuditedBypass='PASS', honestQuotaUsage='PASS', archiveKeepsQuota='PASS',
                    readOnlyDeletionAndReleaseOnce='PASS')


def main():
    t.main(local_cls=ProjectWorkflowCapabilitiesLocal, scenario='project-workflow-capabilities')


if __name__ == '__main__':
    main()
