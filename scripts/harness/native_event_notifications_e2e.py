"""TAS-612. REST, транзакционный outbox, подписанный RPC, inbox и локальный SMTP."""
import secrets
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from issue_acl_e2e import IssueAclLocal
from issue_subresources_e2e import KeyedHttp
from notification_delivery_e2e import NotificationDeliveryLocal


class EventNotificationsLocal(NotificationDeliveryLocal, IssueAclLocal):
    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)

    def smtp_environment(self):
        return {'OWNED_MAILBOX_KEY': self.mailbox_key}

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['JAVA_TOOL_OPTIONS'] = '-XX:ActiveProcessorCount=2'
        if name in ('issue-service', 'project-service'):
            props.update({'taska.tenant-work.outbox.notifications-enabled': 'true',
                          'taska.tenant-work.outbox.job-password': self.password,
                          'taska.tenant-work.outbox.interval': '500ms'})
        if name == 'api-gateway':
            env['ISSUE_GRPC_DEADLINE'] = '12000ms'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for service in ('issue', 'project'):
            self.sql(service + '_db', "ALTER ROLE taska_%s_job PASSWORD '%s';" % (service, self.password))
        self.edge('issue-service', 'project-service', 'ru.taska.b2b.v1.ProjectRecipientService/Check',
                  'checkProjectRecipients', ['SERVICE'], ['memberships:read', 'profiles:read'], 'membership')
        self.refresh()

    @staticmethod
    def wait_for(read, predicate, description):
        deadline = time.monotonic() + 85
        while time.monotonic() < deadline:
            value = read()
            if predicate(value):
                return value
            time.sleep(1)
        raise e.Failure(description)

    def create_fixture_project(self, owner, tenant, actor):
        path = '/api/v1/projects'
        payload = {'projectKey': 'EVN', 'name': 'Owned event notifications'}
        headers = {'Idempotency-Key': str(uuid.uuid4())}
        tenant_id = uuid.UUID(tenant)
        actor_id = uuid.UUID(actor)
        original_project = None
        max_attempts = 4
        for attempt in range(1, max_attempts + 1):
            response = owner.request('POST', path, payload, headers)
            if response.status != 504:
                e.require(response.status == 201, 'Не удалось создать тестовый проект: HTTP %s' % response.status)
                project = uuid.UUID(response.json()['id'])
                if original_project is not None:
                    e.require(project == original_project, 'Повтор изменил идентификатор проекта')
                    print('Создание тестового проекта продолжено после HTTP 504', flush=True)
                return str(project)

            # После таймаута продолжаем только операцию, которую сервис уже записал.
            raw_rows = self.sql('project_db', """
                SELECT project_id, state FROM taska.project_creation_operations
                WHERE tenant_id='%s' AND actor_id='%s' AND request->>'key'='EVN';
                """ % (tenant_id, actor_id))
            rows = [row for row in raw_rows.splitlines() if row.strip()]
            timeout = f'HTTP 504 при подготовке проекта, попытка {attempt} из {max_attempts}'
            e.require(rows, f'{timeout}: операция создания не записана')
            e.require(len(rows) == 1, f'{timeout}: найдено несколько операций создания')
            project_id, state = rows[0].split('|')
            e.require(state in ('CREATING', 'OPEN'), f'{timeout}: состояние операции {state}')
            recorded_project = uuid.UUID(project_id)
            if original_project is not None:
                e.require(recorded_project == original_project, 'Изменилась записанная операция создания проекта')
            if state == 'OPEN':
                project = owner.expect('GET', f'{path}/{recorded_project}', 200).json()
                e.require(uuid.UUID(project['id']) == recorded_project, 'Ответ чтения содержит другой проект')
                print('Тестовый проект уже создан к моменту HTTP 504', flush=True)
                return str(recorded_project)
            original_project = recorded_project
        raise e.Blocked(f'Подготовка тестового проекта не завершилась после {max_attempts} ответов HTTP 504')

    def scenarios(self):
        actor, ((tenant, actor_http), _) = self.seed()
        actor_http.timeout = 70
        owner = KeyedHttp(actor_http)
        self.sql('billing_db', """
            INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
            SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
            WHERE id='00000000-0000-8000-8000-000000000001';
            """ % tenant)
        self.sql('workflow_db', """
            INSERT INTO taska.tenant_workflow_templates
                (tenant_id,template_id,code,version,name,graph_schema_version,graph)
            SELECT '%s',id,code,version,name,graph_schema_version,graph
            FROM taska.workflow_templates WHERE code='DEFAULT';
            """ % tenant)
        t.wait_protected_read(actor_http, '/api/v1/projects/' + str(uuid.uuid4()), 404)
        project = self.create_fixture_project(owner, tenant, actor)
        project_path = '/api/v1/projects/' + project
        workflow = self.ready_workflow(actor_http, project)['items'][0]['workflow']
        initial = next(row['id'] for row in workflow['statuses'] if row['statusKey'] == 'TODO')
        transition = next(row['id'] for row in workflow['transitions'] if row['fromStatusId'] == initial)
        users = []
        for label in ('assignee', 'watcher'):
            user = str(uuid.uuid4())
            self.sql('auth_db', """
                INSERT INTO taska.users(id,email,display_name,status,global_role)
                VALUES('%s','%s@harness.invalid','Owned recipient','ACTIVE','USER');
                """ % (user, label))
            self.sql('tenant_db', """
                INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                VALUES('%s','%s','MEMBER','ACTIVE');
                """ % (tenant, user))
            owner.expect('POST', project_path + '/members', 201, {'userId': user, 'role': 'MEMBER'})
            client, _ = self.member_client(tenant, user, 1)
            client.timeout = 40
            users.append((user, client))
        (assignee, _), (_, watcher_http) = users
        issue = owner.expect('POST', project_path + '/issues', 201,
                             {'issueType': 'TASK', 'summary': 'Owned private title',
                              'description': 'Owned private description', 'priority': 'MEDIUM'}).json()['id']
        issue_path = '/api/v1/issues/' + issue
        sub = project_path + '/issues/' + issue
        KeyedHttp(watcher_http).expect('PUT', sub + '/watchers/me', 200)
        owner.expect('PUT', sub + '/watchers/me', 200)

        self.compose('stop', 'notification-service')
        current = owner.expect('GET', issue_path, 200).json()['issue']
        assigned = owner.expect('PATCH', issue_path, 200, {'assigneeId': assignee},
                                {'If-Match': str(current['version']), 'Idempotency-Key': str(uuid.uuid4())}).json()
        def outbox():
            return self.sql('issue_db', """
                SELECT id,attempts,status FROM taska.outbox_events
                WHERE tenant_id='%s' AND aggregate_id='%s' AND event_type='notification:IssueAssigned';
                """ % (tenant, issue)).strip().split('|')
        first = self.wait_for(outbox, lambda row: len(row) == 3 and int(row[1]) > 0,
                              'Ошибка RPC не осталась в outbox для повтора')
        self.refresh()
        self.compose('cp', str(self.public / 'trust.json'), 'notification-service:/run/trust/trust.json')
        self.compose('up', '-d', '--no-deps', 'notification-service', timeout=180)
        self.wait_ready('http://' + self.compose('port', 'notification-service', '8080').strip())
        self.wait_for(outbox, lambda row: row[0] == first[0] and row[-1] == 'PUBLISHED',
                      'Повтор с прежним ID не завершился')

        owner.expect('PUT', issue_path + '/transition/' + transition, 200, {},
                     {'If-Match': str(assigned['version'])})
        body = {'body': 'Owned private comment text'}
        headers = {'Idempotency-Key': str(uuid.uuid4())}
        comment = owner.expect('POST', sub + '/comments', 200, body, headers).json()
        e.require(owner.expect('POST', sub + '/comments', 200, body, headers).json() == comment,
                  'Повтор комментария изменил ответ')

        expected = {'MEMBER_ADDED', 'ISSUE_ASSIGNED', 'ISSUE_TRANSITIONED', 'ISSUE_COMMENT_CREATED'}
        inbox = '/api/v1/notifications'
        for _, user_http in users:
            items = self.wait_for(lambda: user_http.expect('GET', inbox, 200).json()['items'],
                                  lambda rows: {row['notificationType'] for row in rows} >= expected,
                                  'Inbox не получил все четыре события')
            e.require(len(items) == 4 and all(row['tenantId'] == tenant for row in items),
                      'Дубли уведомлений или чужая компания')
        e.require(not owner.expect('GET', inbox, 200).json()['items'], 'Автор получил своё уведомление')
        self.run_worker(tenant)
        control = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        sent = control.expect('GET', '/messages', 200,
                              headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
        e.require(len(sent) == 8, 'SMTP не получил письмо о каждом событии')
        for message in sent:
            body = message['body']
            e.require('Open your notifications' in body and tenant not in body
                      and 'EVN-' not in body and 'Owned private' not in body,
                      'SMTP получил внутренние данные или неожиданный текст')
        return {'restOutboxInbox': 'PASS', 'rpcRetrySameEvent': 'PASS',
                'assigneeWatcherAndAuthor': 'PASS', 'smtpPrivacy': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='native-event-notifications', local_cls=EventNotificationsLocal)
