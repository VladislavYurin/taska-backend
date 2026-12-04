"""TAS-493: lifecycle типов и инъекции сбоев только в собственный локальный стек."""
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from workflow_acl_e2e import WorkflowAclLocal


class ProjectTypeScenarios:
    def type_create(self, client, path, code, workflow):
        return client.expect('POST', path + '/issue-types', 201,
                             {'code': code, 'name': code, 'color': 'blue', 'workflowId': workflow},
                             {'X-Request-Id': str(uuid.uuid4())}).json()

    def type_operation(self, tenant, project, code, state=None):
        condition = " AND state='%s'" % state if state else ''
        return self.sql('project_db', "SELECT id FROM taska.issue_type_deletions WHERE tenant_id='%s' AND project_id='%s' AND source_code='%s'%s ORDER BY created_at DESC,id DESC LIMIT 1;" %
                        (tenant, project, code, condition)).strip()

    def type_recovered(self, tenant, operation, creation=False):
        table, released = ('issue_type_creations', 'binding_released') if creation else ('issue_type_deletions', 'reservation_released')
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            row = self.sql('project_db', "SELECT state||'/'||%s::text FROM taska.%s WHERE tenant_id='%s' AND id='%s';" %
                           (released, table, tenant, operation)).strip()
            if row in ('COMPLETED/true', 'CANCELLED/true'):
                return row
            time.sleep(0.5)
        raise e.Failure('Type recovery не завершило собственную операцию')

    def type_lifecycle(self, actor, tenant, owner, project, graph, issue, foreign_tenant, other, foreign):
        path = '/api/v1/projects/' + project['id']
        empty = self.type_create(owner, path, 'EMPTY_TYPE', graph['id'])
        owner.expect('DELETE', path + '/issue-types/EMPTY_TYPE', 204, headers={'X-Request-Id': str(uuid.uuid4())})
        e.require(not any(x['code'] == 'EMPTY_TYPE' for x in owner.expect('GET', path + '/issue-types', 200).json()['items']),
                  'Пустой тип остался в реестре')
        source = self.type_create(owner, path, 'MOVE_SOURCE', graph['id'])
        payload = WorkflowAclLocal.graph_payload('Owned source graph', graph)
        payload['issueTypes'] = ['MOVE_SOURCE']
        payload['statuses'].append({'statusKey': 'CUSTOM', 'name': 'Custom', 'category': 'IN_PROGRESS', 'sortOrder': 999})
        payload['transitions'].append({'fromStatusKey': 'TODO', 'toStatusKey': 'CUSTOM', 'name': 'Custom', 'sortOrder': 999, 'hidden': False})
        owner.expect('POST', path + '/workflows', 201, payload, {'X-Request-Id': str(uuid.uuid4())})
        task = owner.expect('POST', path + '/issues', 201,
                            {'issueType': 'MOVE_SOURCE', 'statusKey': 'CUSTOM', 'summary': 'Owned migration',
                             'description': 'Owned private migration text', 'priority': 'MEDIUM'},
                            {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
        error = owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 400,
                             headers={'X-Request-Id': str(uuid.uuid4())}).json()
        e.require(error.get('details', {}).get('reason') == 'ISSUE_TYPE_IN_USE'
                  and error['details'].get('issueCount') == '1', 'Удаление непустого типа потеряло точный отказ')
        body = {'moveIssuesTo': 'BUG', 'expectedGeneration': source['generation']}
        error = owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 400, body,
                             {'X-Request-Id': str(uuid.uuid4())}).json()
        e.require(error.get('details', {}).get('reason') == 'ISSUE_STATUSES_UNMAPPED', 'Пропущено обязательное сопоставление статуса')
        cancelled = self.type_operation(tenant, project['id'], 'MOVE_SOURCE', 'CANCELLED')
        e.require(bool(cancelled), 'Отказ не закрыл cancellation journal')
        self.direct(owner, actor, tenant, project['id'], graph, issue, 'type-late', cancelled)
        e.require(self.sql('issue_db', "SELECT issue_type||'/'||status_key||'/'||version FROM taska.issues WHERE tenant_id='%s' AND id='%s';" % (tenant, task)).strip() == 'MOVE_SOURCE/CUSTOM/1',
                  'Отказ/поздний Apply изменил issue')
        body['statusMappings'] = {'CUSTOM': 'TODO'}
        headers = {'X-Request-Id': str(uuid.uuid4())}
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 204, body, headers)
        operation = self.type_operation(tenant, project['id'], 'MOVE_SOURCE', 'COMPLETED')
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 204, body, headers)
        e.require(self.sql('issue_db', "SELECT issue_type||'/'||status_key||'/'||version FROM taska.issues WHERE tenant_id='%s' AND id='%s';" % (tenant, task)).strip() == 'BUG/TODO/2',
                  'Перенос/replay изменил неверный тип, статус или версию')
        self.type_effect_once(tenant, operation, task)
        recreated = self.type_create(owner, path, 'MOVE_SOURCE', graph['id'])
        e.require(recreated['generation'] != source['generation'], 'Воссозданный код сохранил старое поколение')
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 204, body, headers)
        current = owner.expect('GET', path + '/issue-types', 200).json()['items']
        e.require(any(x['code'] == 'MOVE_SOURCE' and x['generation'] == recreated['generation'] for x in current),
                  'Старый повтор удалил новое поколение')
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 409, body, {'X-Request-Id': str(uuid.uuid4())})
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 409, {'moveIssuesTo': 'BUG'}, {'X-Request-Id': str(uuid.uuid4())})
        owner.expect('DELETE', path + '/issue-types/MOVE_SOURCE', 204, headers={'X-Request-Id': str(uuid.uuid4())})
        other.expect('DELETE', path + '/issue-types/EXTRA', 404, headers={'X-Request-Id': str(uuid.uuid4())})
        foreign_path = '/api/v1/projects/' + foreign['id']
        for code in ('STORY', 'BUG'):
            other.expect('DELETE', foreign_path + '/issue-types/' + code, 204, headers={'X-Request-Id': str(uuid.uuid4())})
        error = other.expect('DELETE', foreign_path + '/issue-types/TASK', 400, headers={'X-Request-Id': str(uuid.uuid4())}).json()
        e.require(error.get('details', {}).get('reason') == 'LAST_ISSUE_TYPE', 'Удалён последний тип')
        self.type_failure_recovery(actor, tenant, owner, project, graph)
        self.type_creation_cancel_recovery(actor, tenant, owner, project, graph, issue)
        self.type_pat_recovery(actor, tenant, owner, project, graph)
        return dict(typeMoveAndReplay='PASS', typeRefusalsPreserveIssues='PASS', typeGenerations='PASS',
                    lateRpcAndRecoveryAuthority='PASS', typeRecoveryAfterIssueCommit='PASS', creationRecoveryAfterBinding='PASS',
                    creationCancellationAndLateApply='PASS', patGrantAndRevokedRecovery='PASS')

    def type_effect_once(self, tenant, operation, task):
        e.require(self.sql('issue_db', "SELECT count(*) FROM taska.issue_history WHERE tenant_id='%s' AND issue_id='%s' AND event_type='UPDATED';" % (tenant, task)).strip() == '1',
                  'Перенос повторил историю')
        e.require(self.sql('issue_db', "SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s' AND operation_id='%s' AND event_type='IssueUpdated';" % (tenant, operation)).strip() == '1',
                  'Перенос повторил outbox')
        e.require(self.sql('issue_db', "SELECT count(*) FROM taska.type_migration_fences WHERE tenant_id='%s' AND operation_id='%s' AND active;" % (tenant, operation)).strip() == '0',
                  'Terminal операция сохранила активный issue fence')
        e.require(self.sql('workflow_db', "SELECT count(*) FROM taska.issue_type_move_workflow_pins WHERE tenant_id='%s' AND operation_id='%s' AND NOT released;" % (tenant, operation)).strip() == '0',
                  'Terminal операция сохранила workflow pin')

    def type_failure_recovery(self, actor, tenant, owner, project, graph):
        path = '/api/v1/projects/' + project['id']
        source = self.type_create(owner, path, 'RECOVER_SOURCE', graph['id'])
        task = owner.expect('POST', path + '/issues', 201,
                            {'issueType': 'RECOVER_SOURCE', 'summary': 'Owned recovery', 'description': 'Owned fixture', 'priority': 'MEDIUM'},
                            {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
        self.sql('project_db', 'ALTER TABLE taska.project_settings ADD CONSTRAINT owned_type_commit_failure CHECK(false) NOT VALID;')
        try:
            error = owner.expect('DELETE', path + '/issue-types/RECOVER_SOURCE', 503,
                                 {'moveIssuesTo': 'BUG', 'expectedGeneration': source['generation']},
                                 {'X-Request-Id': str(uuid.uuid4())}).json()
        finally:
            self.sql('project_db', 'ALTER TABLE taska.project_settings DROP CONSTRAINT owned_type_commit_failure;')
        operation = error.get('details', {}).get('operationId')
        e.require(operation == self.type_operation(tenant, project['id'], 'RECOVER_SOURCE'), 'Неопределённый ответ потерял operationId')
        e.require(self.sql('issue_db', "SELECT state FROM taska.type_migration_receipts WHERE tenant_id='%s' AND operation_id='%s';" % (tenant, operation)).strip() == 'APPLIED',
                  'Инъекция не достигла issue commit')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, actor))
        try:
            e.require(owner.request('GET', path).status in (401, 403, 404), 'Отозванный actor сохранил доступ')
            self.sql('project_db', "UPDATE taska.issue_type_deletions SET updated_at=now()-interval '61 seconds' WHERE tenant_id='%s' AND id='%s';" % (tenant, operation))
            e.require(self.type_recovered(tenant, operation) == 'COMPLETED/true', 'Recovery откатил уже committed перенос')
            self.type_effect_once(tenant, operation, task)
        finally:
            self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='ACTIVE',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, actor))
        generation = int(self.sql('tenant_db', "SELECT version FROM taska.tenant_memberships WHERE tenant_id='%s' AND user_id='%s';" % (tenant, actor)).strip())
        fresh, _ = self.member_client(tenant, actor, generation)
        owner.token = fresh.token
        t.wait_protected_read(owner, '/api/v1/tenants/' + tenant + '/capabilities', 200)
        e.require(not any(x['code'] == 'RECOVER_SOURCE' for x in owner.expect('GET', path + '/issue-types', 200).json()['items']), 'Recovery не удалил исходное поколение')
        self.sql('project_db', 'ALTER TABLE taska.project_settings ADD CONSTRAINT owned_creation_commit_failure CHECK(false) NOT VALID;')
        try:
            error = owner.expect('POST', path + '/issue-types', 503,
                                 {'code': 'RECOVER_CREATE', 'name': 'Recovered', 'color': 'blue', 'workflowId': graph['id']},
                                 {'X-Request-Id': str(uuid.uuid4())}).json()
        finally:
            self.sql('project_db', 'ALTER TABLE taska.project_settings DROP CONSTRAINT owned_creation_commit_failure;')
        operation = error.get('details', {}).get('operationId')
        e.require(bool(operation), 'Неопределённое создание потеряло operationId')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_issue_types WHERE tenant_id='%s' AND project_id='%s' AND code='RECOVER_CREATE';" % (tenant, project['id'])).strip() == '0',
                  'Ошибка project commit опубликовала неподтверждённый тип')
        self.sql('project_db', "UPDATE taska.issue_type_creations SET updated_at=now()-interval '61 seconds' WHERE tenant_id='%s' AND id='%s';" % (tenant, operation))
        e.require(self.type_recovered(tenant, operation, True) == 'COMPLETED/true', 'Recovery не довело APPLIED binding вперёд')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_issue_types WHERE tenant_id='%s' AND project_id='%s' AND code='RECOVER_CREATE';" % (tenant, project['id'])).strip() == '1',
                  'Recovery создания потеряло тип или создало дубликат')

    def type_creation_cancel_recovery(self, actor, tenant, owner, project, graph, issue):
        path = '/api/v1/projects/' + project['id']
        # Останавливается только контейнер данного signed RUN, общий стенд не используется.
        self.compose('stop', 'workflow-service')
        try:
            error = owner.expect('POST', path + '/issue-types', 503,
                                 {'code': 'CANCEL_CREATE', 'name': 'Cancelled', 'color': 'blue', 'workflowId': graph['id']},
                                 {'X-Request-Id': str(uuid.uuid4())}).json()
        finally:
            self.compose('start', 'workflow-service')
        operation = error.get('details', {}).get('operationId')
        e.require(bool(operation), 'Недоступный binding потерял operationId')
        self.ready_workflow(owner, project['id'])
        self.sql('project_db', "UPDATE taska.issue_type_creations SET updated_at=now()-interval '61 seconds' WHERE tenant_id='%s' AND id='%s';" % (tenant, operation))
        e.require(self.type_recovered(tenant, operation, True) == 'CANCELLED/true', 'Recovery допустило новую операцию вместо отмены неизвестного binding')
        self.direct(owner, actor, tenant, project['id'], graph, issue, 'creation-late', operation)
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_issue_types WHERE tenant_id='%s' AND project_id='%s' AND code='CANCEL_CREATE';" % (tenant, project['id'])).strip() == '0',
                  'Поздний Apply опубликовал отменённый тип')
        e.require(self.sql('workflow_db', "SELECT count(*) FROM taska.issue_type_move_workflow_pins WHERE tenant_id='%s' AND operation_id='%s' AND NOT released;" % (tenant, operation)).strip() == '0',
                  'Отменённое создание оставило pin')

    def type_pat_recovery(self, actor, tenant, owner, project, graph):
        path = '/api/v1/projects/' + project['id']
        # Отдельный fixture-флаг выдачи PAT не меняет проверяемые configuration flags типов.
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) SELECT key,(SELECT coalesce(max(v.version),0)+1 FROM taska.platform_configuration_versions v WHERE v.key=d.key),value_type,'true'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions d WHERE key='FREE_PERSONAL_API_TOKENS';" % actor)
        created = owner.expect('POST', '/api/v1/account/tenant-tokens', 201,
                               {'tenantId': tenant, 'name': 'Owned type lifecycle', 'scopes': ['write'], 'expiresInDays': 30},
                               {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(set(created['metadata']['scopes']) == {'read', 'write'}, 'PAT write не включает нужные read/write')
        # ID credential и integration grant различаются; сравниваем с primary владельца.
        grant = self.sql('auth_db', "SELECT g.id||'/'||g.version FROM taska.personal_access_tokens p JOIN taska.integration_grants g ON g.id=p.integration_grant_id AND g.user_id=p.user_id WHERE p.id='%s' AND p.user_id='%s' AND g.tenant_id='%s';" % (created['metadata']['id'], actor, tenant)).strip()
        e.require(bool(grant), 'PAT не связан с собственным tenant grant')
        pat = e.Http(self.state['origin'], created['secret'])
        pat.timeout = 60
        t.wait_protected_read(pat, path + '/issue-types', 200)
        self.type_create(pat, path, 'PAT_TYPE', graph['id'])
        pat.expect('PATCH', path + '/issue-types/PAT_TYPE', 200, {'name': 'PAT updated'})
        pat.expect('DELETE', path + '/issue-types/PAT_TYPE', 204, headers={'X-Request-Id': str(uuid.uuid4())})
        self.sql('project_db', 'ALTER TABLE taska.project_settings ADD CONSTRAINT owned_pat_commit_failure CHECK(false) NOT VALID;')
        try:
            error = pat.expect('POST', path + '/issue-types', 503,
                               {'code': 'PAT_RECOVER', 'name': 'PAT recovered', 'color': 'blue', 'workflowId': graph['id']},
                               {'X-Request-Id': str(uuid.uuid4())}).json()
        finally:
            self.sql('project_db', 'ALTER TABLE taska.project_settings DROP CONSTRAINT owned_pat_commit_failure;')
        operation = error.get('details', {}).get('operationId')
        e.require(bool(operation), 'PAT pending не вернул operationId')
        e.require(self.sql('project_db', "SELECT grant_id||'/'||grant_generation FROM taska.project_type_operations WHERE tenant_id='%s' AND id='%s';" % (tenant, operation)).strip() == grant,
                  'Журнал потерял исходный PAT grant/generation')
        owner.expect('DELETE', '/api/v1/users/me/access-tokens/' + created['metadata']['id'], 204)
        e.require(pat.request('GET', path).status in (401, 403), 'Отозванный PAT сохранил доступ')
        self.sql('project_db', "UPDATE taska.issue_type_creations SET updated_at=now()-interval '61 seconds' WHERE tenant_id='%s' AND id='%s';" % (tenant, operation))
        e.require(self.type_recovered(tenant, operation, True) == 'COMPLETED/true', 'Отзыв PAT помешал завершению прежнего APPLIED binding')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_issue_types WHERE tenant_id='%s' AND project_id='%s' AND code='PAT_RECOVER';" % (tenant, project['id'])).strip() == '1',
                  'PAT recovery потеряло registry generation')
