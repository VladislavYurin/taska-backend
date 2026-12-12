"""TAS-362: comments/worklogs через REST, подписанный RPC и реальные tenant PostgreSQL."""
import uuid
from datetime import date, timedelta
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor

import e2e as e
import trusted_rpc_e2e as t
from issue_acl_e2e import IssueAclLocal


class KeyedHttp:
    """Каждая новая команда получает свой ключ; повторы явно передают прежний ключ."""
    def __init__(self, client):
        self.client = client
    def request(self, method, path, body=None, headers=None):
        if method in ('POST', 'PUT', 'DELETE'):
            headers = {'Idempotency-Key': str(uuid.uuid4()), **(headers or {})}
        return self.client.request(method, path, body, headers)
    def expect(self, method, path, status, body=None, headers=None):
        return e.Http.expect(self, method, path, status, body, headers)


class IssueSubresourcesLocal(IssueAclLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'issue-service':
            env['MAX_FUTURE_DAYS'] = '3'
        if name == 'api-gateway':
            # Две параллельные цепочки RPC делят ресурсы собственного Docker-стека.
            env['ISSUE_GRPC_DEADLINE'] = '12000ms'

    def sql(self, database, statement):
        # Диагностика отказа остаётся приватным артефактом своего прогона.
        return e.run_command(['docker', 'compose', '--env-file', '/dev/null', '-p', self.project,
            '-f', str(self.compose_file), 'exec', '-T', 'database', 'psql', '-X', '-qAt', '-U', 'taska',
            '-d', database, '-v', 'ON_ERROR_STOP=1'], self.root, 600, statement,
            diagnostic_path=self.dir / 'subresources-sql-diagnostic.json')

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('issue-service', 'auth-service', 'ru.taska.b2b.v1.ProjectDirectoryService/Profiles',
                  'readProjectProfiles', ['SERVICE'], ['memberships:read', 'profiles:read'], 'membership')
        self.refresh()

    def subresource_state(self, tenant, issue):
        return self.sql('issue_db', "SELECT jsonb_build_object('spent',time_spent_minutes,'remaining',remaining_estimate_minutes,'version',version,'comments',(SELECT count(*) FROM taska.issue_comments WHERE tenant_id='%s'),'worklogs',(SELECT count(*) FROM taska.issue_worklogs WHERE tenant_id='%s'),'history',(SELECT count(*) FROM taska.issue_history WHERE tenant_id='%s'),'outbox',(SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s'),'receipts',(SELECT count(*) FROM taska.issue_subresource_receipts WHERE tenant_id='%s')) FROM taska.issues WHERE tenant_id='%s' AND id='%s';" % (tenant, tenant, tenant, tenant, tenant, tenant, issue)).strip()

    def scenarios(self):
        actor, clients = self.seed()
        fixtures = []
        for tenant, client in clients:
            client.timeout = 60
            client = KeyedHttp(client)
            project, issue = str(uuid.uuid4()), str(uuid.uuid4())
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by,admission_state) VALUES('%s','%s','SUB','Owned subresources','%s','OPEN');INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','ADMIN','%s',1);" % (tenant, project, actor, tenant, project, actor, actor))
            self.sql('issue_db', "INSERT INTO taska.project_counters(tenant_id,project_id,next_issue_number,lifetime_created) VALUES('%s','%s',2,1);" % (tenant, project))
            self.sql('issue_db', "INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id,remaining_estimate_minutes) VALUES('%s','%s','%s',1,'SUB-1','TASK','Owned subresource fixture','TODO','MEDIUM','%s',120);" % (tenant, issue, project, actor))
            path = '/api/v1/projects/' + project + '/issues/' + issue
            t.wait_protected_read(client, path + '/comments', 200)
            t.wait_protected_read(client, path + '/worklogs', 200)
            empty = client.expect('GET', path + '/worklogs', 200).json()
            e.require(empty['items'] == [] and empty['maxFutureDays'] == 3, 'Empty page lost the configured work date limit')
            fixtures.append((tenant, client, project, issue, path))
        tenant, owner, project, issue, path = fixtures[0]
        _, other, foreign_project, foreign_issue, foreign_path = fixtures[1]
        # Каталог прогревается отдельным чтением собственного профиля до первой записи.
        t.wait_protected_read(owner, '/api/v1/projects/' + project + '/members', 200)
        before_missing_key = self.subresource_state(tenant, issue)
        owner.client.expect('POST', path + '/comments', 400, {'body': 'Без ключа'})
        e.require(self.subresource_state(tenant, issue) == before_missing_key, 'Missing key refusal changed state')
        comment_body = {'body': 'Свободный текст: имя внутри текста не переписывается'}
        headers = {'Idempotency-Key': str(uuid.uuid4())}
        comment = owner.expect('POST', path + '/comments', 200, comment_body, headers).json()
        before = self.subresource_state(tenant, issue)
        e.require(owner.expect('POST', path + '/comments', 200, comment_body, headers).json() == comment, 'Comment replay differs')
        e.require(self.subresource_state(tenant, issue) == before, 'Comment replay changed effects')
        mismatch = owner.expect('POST', path + '/comments', 409, {'body': 'Другое содержимое'}, headers).json()
        e.require(mismatch['details']['code'] == 'IDEMPOTENCY_KEY_REUSED', 'Idempotency conflict lost its code')
        latest_work_date = owner.expect('GET', path + '/worklogs', 200).json()['latestWorkDate']
        work_body = {'spentMinutes': 30, 'workDate': latest_work_date,
                     'comment': 'Приватный учёт'}
        work_headers = {'Idempotency-Key': str(uuid.uuid4())}
        work = owner.expect('POST', path + '/worklogs', 201, work_body, work_headers).json()
        before = self.subresource_state(tenant, issue)
        e.require(owner.expect('POST', path + '/worklogs', 201, work_body, work_headers).json() == work, 'Worklog replay differs')
        e.require(self.subresource_state(tenant, issue) == before, 'Worklog replay doubled totals')
        listed_worklogs = owner.expect('GET', path + '/worklogs', 200).json()
        e.require(work['version'] == 1 and listed_worklogs['items'][0]['version'] == work['version']
                  and listed_worklogs['maxFutureDays'] == 3
                  and listed_worklogs['latestWorkDate'] == latest_work_date,
                  'Worklog page lost its version or date limit')
        future = (date.fromisoformat(latest_work_date) + timedelta(days=1)).isoformat()
        before_validation = self.subresource_state(tenant, issue)
        invalid = owner.expect('POST', path + '/worklogs', 400, {**work_body, 'workDate': future}).json()
        e.require(invalid.get('details', {}).get('code') == 'INVALID_WORK_DATE', 'Future create lost validation cause')
        invalid = owner.expect('PUT', path + '/worklogs/' + work['id'], 400, {'workDate': future}).json()
        e.require(invalid.get('details', {}).get('code') == 'INVALID_WORK_DATE', 'Future update lost validation cause')
        invalid = owner.expect('PUT', path + '/worklogs/' + work['id'], 400, {}).json()
        e.require(invalid.get('details', {}).get('code') == 'EMPTY_WORKLOG_UPDATE', 'Empty update was not refused')
        e.require(self.subresource_state(tenant, issue) == before_validation, 'Worklog validation changed state')
        comment_path = path + '/comments/' + comment['id']
        work_path = path + '/worklogs/' + work['id']
        owner.expect('PUT', comment_path, 200, {'body': comment_body['body']}, {'If-Match': '1', 'Idempotency-Key': str(uuid.uuid4())})
        before = self.subresource_state(tenant, issue)
        stale = owner.expect('PUT', comment_path, 409, {'body': 'Отказ'},
                             {'If-Match': '1', 'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(stale['details']['code'] == 'VERSION_CONFLICT', 'Comment version conflict lost its code')
        owner.expect('PUT', '/api/v1/projects/' + foreign_project + '/issues/' + issue + '/comments/' + comment['id'], 404, comment_body)
        other.expect('DELETE', foreign_path + '/worklogs/' + work['id'], 404)
        e.require(self.subresource_state(tenant, issue) == before, 'Foreign path or stale version changed effects')
        start_writes = Barrier(2)
        def concurrent_update(minutes):
            start_writes.wait(timeout=10)
            return owner.request('PUT', work_path, {'spentMinutes': minutes},
                {'If-Match': str(work['version']), 'Idempotency-Key': str(uuid.uuid4())})
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(concurrent_update, (40, 50)))
        statuses = sorted(result.status for result in outcomes)
        e.require(statuses == [200, 409], 'Concurrent worklog CAS returned %s' % statuses)
        winner = next(result.json() for result in outcomes if result.status == 200)
        conflict = next(result.json() for result in outcomes if result.status == 409)
        e.require(winner['version'] == work['version'] + 1 and conflict['details']['code'] == 'VERSION_CONFLICT',
                  'Worklog update lost its new version or conflict code')
        # Участник читает, но не меняет чужой комментарий; менеджер worklog проверяется отдельно.
        member = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','subresources-member@harness.invalid','Старое приватное имя','ACTIVE','USER');" % member)
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        self.sql('project_db', "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','MEMBER','%s',1);" % (tenant, project, member, actor))
        client, _ = self.member_client(tenant, member, 1)
        client = KeyedHttp(client)
        t.wait_protected_read(client, path + '/comments', 200)
        before = self.subresource_state(tenant, issue)
        for resource in (comment_path, work_path):
            denied = client.expect('DELETE', resource, 403).json()
            e.require(denied['details']['code'] == 'RESOURCE_AUTHOR_REQUIRED'
                      and denied['message'] == 'Only the author may modify this entry',
                      'Author refusal lost its code or English message')
        e.require(self.subresource_state(tenant, issue) == before, 'Foreign author refusal changed state')
        member_comment_key = {'Idempotency-Key': str(uuid.uuid4())}
        authored = client.expect('POST', path + '/comments', 200, comment_body, member_comment_key).json()
        own_work = client.expect('POST', path + '/worklogs', 201, work_body, {'Idempotency-Key': str(uuid.uuid4())}).json()
        before = self.subresource_state(tenant, issue)
        self.sql('project_db', "UPDATE taska.project_members SET role='VIEWER' WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';" % (tenant, project, member))
        client.expect('GET', path + '/comments', 200)
        client.expect('POST', path + '/comments', 403, comment_body)
        e.require(self.subresource_state(tenant, issue) == before, 'Viewer write changed effects')
        self.sql('project_db', "UPDATE taska.project_members SET role='MEMBER' WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';" % (tenant, project, member))
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member))
        e.require(client.request('POST', path + '/comments', comment_body, member_comment_key).status in (401, 403), 'Suspended author replay retained access')
        e.require(self.subresource_state(tenant, issue) == before, 'Suspended author changed effects')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='REMOVED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member))
        e.require(client.request('POST', path + '/comments', comment_body, member_comment_key).status in (401, 403), 'Removed author replay retained access')
        e.require(self.subresource_state(tenant, issue) == before, 'Removed membership changed effects')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='ACTIVE',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member))
        owner.expect('DELETE', path + '/comments/' + authored['id'], 403)
        manager_delete = {'If-Match': str(own_work['version']), 'Idempotency-Key': str(uuid.uuid4())}
        owner.expect('DELETE', path + '/worklogs/' + own_work['id'], 204, headers=manager_delete)
        after_manager_delete = self.subresource_state(tenant, issue)
        owner.expect('DELETE', path + '/worklogs/' + own_work['id'], 204, headers=manager_delete)
        e.require(self.subresource_state(tenant, issue) == after_manager_delete, 'Manager delete replay changed effects')
        e.require(authored['author']['displayName'] == 'Старое приватное имя', 'Current author profile missing')
        self.sql('issue_db', "INSERT INTO taska.issue_history(tenant_id,issue_id,event_type,actor_user_id,occurred_at,payload) "
                 "VALUES('%s','%s','UPDATED','%s',now(),jsonb_build_object('authorUserId','%s',"
                 "'actorSnapshot',jsonb_build_object('displayName','Private snapshot','email','private@example.invalid')));"
                 % (tenant, issue, member, member))
        before_deletion = self.subresource_state(tenant, issue)
        self.sql('auth_db', "UPDATE taska.users SET status='BLOCKED',account_deleted_at=now(),auth_version=auth_version+1, "
                 "email='retired@harness.invalid' WHERE id='%s';" % member)
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='REMOVED',version=version+1,removed_at=now() "
                 "WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member))
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status) VALUES "
                 "('%s','subresources-member@harness.invalid','New registration','ACTIVE');" % uuid.uuid4())
        e.require(self.subresource_state(tenant, issue) == before_deletion, 'Account deletion removed issue history/content')
        listed = owner.expect('GET', path + '/comments', 200).json()
        hidden = next(row for row in listed['items'] if row['id'] == authored['id'])
        expected = {'id': member, 'displayName': 'Удалённый пользователь'}
        e.require(hidden['author']['displayName'] == expected['displayName'] and hidden['authorUserId'] == member
                  and hidden['body'] == comment_body['body'], 'Deleted author privacy/body contract broken')
        details = owner.expect('GET', '/api/v1/issues/' + issue, 200).json()
        historical = [row for row in details['history'] if row.get('actorUserId') == member]
        e.require(historical and all(row.get('actor', {}).get('displayName') == expected['displayName']
                                     for row in historical), 'Deleted history actor unresolved')
        for stale in ('Старое приватное имя', 'subresources-member@harness.invalid', 'Private snapshot',
                      'private@example.invalid', 'New registration'):
            e.require(stale not in str([listed, details]), 'Deleted author profile leaked')
        e.require(self.subresource_state(tenant, issue) == before_deletion, 'Public rendering rewrote issue history')
        # Архив, soft-delete задачи и отзыв членства запрещают записи без побочных эффектов.
        delete_comment = {'If-Match': '2', 'Idempotency-Key': str(uuid.uuid4())}
        owner.expect('DELETE', comment_path, 204, headers=delete_comment)
        after_delete_comment = self.subresource_state(tenant, issue)
        for resource in (comment_path, path + '/worklogs/' + own_work['id']):
            missing = owner.expect('DELETE', resource, 404).json()
            e.require(missing['details']['code'] == 'RESOURCE_NOT_FOUND'
                      and missing['message'] != missing['details']['code'], 'Missing resource lost its code or message')
        owner.expect('DELETE', comment_path, 204, headers=delete_comment)
        e.require(self.subresource_state(tenant, issue) == after_delete_comment, 'Comment delete replay changed effects')
        panel = owner.expect('GET', '/api/v1/issues/' + issue, 200).json()['issue']
        rows = owner.expect('GET', path + '/comments', 200).json()
        e.require(panel['commentCount'] == rows['totalCount'], 'Panel comment count differs from scoped list')
        active_minutes = int(self.sql('issue_db', "SELECT COALESCE(sum(spent_minutes),0) FROM taska.issue_worklogs WHERE tenant_id='%s' AND issue_id='%s' AND deleted_at IS NULL;" % (tenant, issue)).strip())
        e.require(panel['timeSpentMinutes'] == active_minutes and panel['remainingEstimateMinutes'] == 120 - active_minutes, 'Panel time totals differ from active worklogs')
        before = self.subresource_state(tenant, issue)
        self.sql('project_db', "UPDATE taska.projects SET archived_at=now() WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        archived = owner.expect('POST', path + '/worklogs', 403, work_body,
            {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(archived.get('details', {}).get('code') == 'INVALID_STATE', 'Archive refusal lost its cause')
        self.sql('project_db', "UPDATE taska.projects SET archived_at=NULL WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        e.require(self.subresource_state(tenant, issue) == before, 'Archived refusal changed effects')
        self.sql('issue_db', "UPDATE taska.issues SET deleted_at=now() WHERE tenant_id='%s' AND id='%s';" % (tenant, issue))
        owner.expect('POST', path + '/comments', 404, comment_body)
        e.require(self.subresource_state(tenant, issue) == before, 'Deleted issue accepted effects')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, actor))
        e.require(owner.request('POST', path + '/comments', comment_body).status in (401, 403), 'Suspended membership retained access')
        e.require(self.subresource_state(tenant, issue) == before, 'Suspended refusal changed state')
        return {key: 'PASS' for key in ('nestedTenantIsolation', 'authorAndManagerRules', 'atomicReplayAndTotals',
                'concurrentVersionConflict', 'deletedAuthorPrivacy', 'archivedDeletedRevokedRefusal', 'removedMembershipRefusal', 'worklogValidationParity')}


def main():
    t.main(description=__doc__, scenario='issue-subresources', local_cls=IssueSubresourcesLocal)


if __name__ == '__main__':
    main()
