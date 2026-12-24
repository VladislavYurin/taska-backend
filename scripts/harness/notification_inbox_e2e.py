"""TAS-325: owned eight-service REST/mTLS/PostgreSQL notification admission and inbox.

No shared rollout, broker bridge, SMTP send or Telegram network delivery is exercised.
"""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from account_profile_e2e import AccountProfileLocal
from project_acl_e2e import ProjectAclLocal
from tenant_rename_e2e import TenantRenameLocal



def wait_notification_dependencies(client, tenant, project):
    """Проверяет доступные текущему участнику primary перед первой публикацией."""
    t.wait_protected_read(client, '/api/v1/tenants/' + tenant + '/capabilities', 200, timeout=120)
    t.wait_protected_read(client, '/api/v1/projects/' + project + '/members', 200, timeout=120)


class NotificationInboxLocal(ProjectAclLocal):
    modules = ProjectAclLocal.modules + ('notification-service',)

    def __init__(self, *args):
        super().__init__(*args)
        self.webhook_secret = secrets.token_urlsafe(32)

    def compose(self, *args, timeout=600, input_text=None):
        return e.run_command(['docker', 'compose', '--env-file', '/dev/null', '-p', self.project,
                              '-f', str(self.compose_file), *args], self.root, timeout, input_text,
                             diagnostic_path=self.dir / 'notification-compose-diagnostic.json')

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'notification-service':
            env.update({'SPRING_PROFILES_ACTIVE': 'tenant-storage',
                        'SPRING_R2DBC_USERNAME': 'taska_notification_app', 'SPRING_R2DBC_PASSWORD': self.password,
                        'SPRING_LIQUIBASE_USER': 'taska_notification_deployer', 'SPRING_LIQUIBASE_PASSWORD': self.password,
                        'NOTIFICATION_TELEGRAM_ENABLED': 'true', 'NOTIFICATION_TELEGRAM_BOT_USERNAME': 'owned_test_bot',
                        'NOTIFICATION_TELEGRAM_BOT_TOKEN': '123456:owned_fixture_only',
                        'NOTIFICATION_TELEGRAM_WEBHOOK_SECRET': self.webhook_secret})
            props.update({'notification.telegram.enabled': 'true', 'notification.telegram.bot-username': 'owned_test_bot',
                          'notification.telegram.bot-token': '123456:owned_fixture_only',
                          'notification.telegram.webhook-secret': self.webhook_secret,
                          'spring.mail.host': '127.0.0.1', 'spring.mail.port': '1'})
        if name == 'api-gateway':
            # В локальном Compose первый mTLS-вызов иногда расходует почти весь лимит в 3 с.
            env.update({'NOTIFICATION_GRPC_DEADLINE': '10s', 'NOTIFICATION_TELEGRAM_ENABLED': 'true',
                        'NOTIFICATION_TELEGRAM_WEBHOOK_SECRET': self.webhook_secret})

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name == 'notification-service':
            service.setdefault('ports', []).append('127.0.0.1::9090')

    def start_applications(self):
        for name in ('auth-service', 'tenant-service', 'billing-service', 'project-service',
                     'workflow-service', 'issue-service', 'notification-service', 'api-gateway'):
            self.refresh()
            self.compose('cp', str(self.public / 'trust.json'), name + ':/run/trust/trust.json')
            self.compose('up', '-d', '--no-deps', name, timeout=180)
            self.wait_ready('http://' + self.compose('port', name, '8080').strip())

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.compose('exec', '-T', 'database', 'psql', '-v', 'ON_ERROR_STOP=1', '-U', 'taska', '-d', 'notification_db',
                     '-v', 'service=notification', '-v', 'schema=taska', '-f', '/tmp/bootstrap.psql')
        self.sql('notification_db', "CREATE SCHEMA notification_liquibase AUTHORIZATION taska_notification_migrator;ALTER ROLE taska_notification_app PASSWORD '%s';ALTER ROLE taska_notification_deployer PASSWORD '%s';" % (self.password, self.password))
        routes = json.loads((self.root / 'grpc-common-lib/src/main/resources/security/rpc-route-policies.json').read_text())['routes']
        for route in routes:
            if route['audience'] == 'notification-service':
                if route['tenantRequired']:
                    self.edge('api-gateway', route['audience'], route['rpc'], route['action'], ['WEB_TENANT'], ['read', 'write'])
                else:
                    self.edge('api-gateway', route['audience'], route['rpc'], route['action'], ['WEB_GLOBAL'],
                              ['account:read', 'account:write'], mode='NONE')
                    self.edge('api-gateway', route['audience'], route['rpc'], route['action'], ['WEB_TENANT'],
                              ['read', 'write'], mode='BOUND')
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest', ['WEB_GLOBAL'],
                  ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AuthSessionService/CreateTenantSession',
                  'createTenantSession', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        for purpose in ('NOTIFICATION_CONTACT', 'outbox'):
            self.edge('notification-service', 'auth-service', 'ru.taska.b2b.v1.NotificationContactService/Read',
                      'readNotificationContact', ['SERVICE'], ['notifications:contact'], purpose, 'NONE')
        self.edge('notification-service', 'auth-service', 'ru.taska.b2b.v1.NotificationContactService/Read',
                  'readNotificationContact', ['SERVICE'], ['notifications:contact', 'read'], 'NOTIFICATION_CONTACT', 'NONE')
        self.edge('issue-service', 'auth-service', 'ru.taska.b2b.v1.NotificationContactService/Read',
                  'readNotificationContact', ['SERVICE'], ['notifications:contact'], 'NOTIFICATION_CONTACT', 'NONE')
        self.edge('notification-service', 'tenant-service', 'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('notification-service', 'tenant-service', 'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        for method, action in (('Scope', 'notificationProjectScopes'), ('Check', 'checkProjectRecipients')):
            self.edge('notification-service', 'project-service', 'ru.taska.b2b.v1.ProjectRecipientService/' + method,
                      action, ['SERVICE'], ['memberships:read', 'profiles:read'], 'membership')
        ingress = 'ru.taska.b2b.v1.NotificationIngressService/'
        for producer in ('issue-service', 'project-service'):
            for purpose in ('NOTIFICATION_INGEST', 'outbox'):
                self.edge(producer, 'notification-service', ingress + 'PublishTenantEvent',
                          'publishTenantNotificationEvent', ['SERVICE'], ['notifications:publish'], purpose)
        self.edge('auth-service', 'notification-service', ingress + 'PublishAccountEvent',
                  'publishAccountNotificationEvent', ['SERVICE'], ['notifications:publish'], 'NOTIFICATION_INGEST', 'NONE')
        for producer in ('billing-service', 'issue-service'):
            self.edge(producer, 'notification-service', ingress + 'CreateOwnerNotice',
                      'createOwnerNotificationNotice', ['SERVICE'], ['notifications:publish'], 'NOTIFICATION_INGEST')
        self.refresh()

    def probe(self, mode, issuer, **params):
        libraries = self.material / 'notification-probe-libs'
        if not libraries.exists():
            libraries.mkdir(mode=0o700)
            with zipfile.ZipFile(self.dir / 'jars/notification-service.jar') as archive:
                for item in archive.infolist():
                    if item.filename.startswith('BOOT-INF/lib/') and item.filename.endswith('.jar'):
                        (libraries / Path(item.filename).name).write_bytes(archive.read(item))
        parameters = self.material / ('notification-probe-' + str(uuid.uuid4()) + '.json')
        auth_port = int(self.compose('port', 'auth-service', '9090').strip().rsplit(':', 1)[1])
        target_service = params.get('targetService', 'auth-service' if mode in ('contact', 'recoveryOutbox', 'classicValidate') else 'notification-service')
        target_port = int(self.compose('port', target_service, '9090').strip().rsplit(':', 1)[1])
        e.private_json(parameters, {'material': str(self.material), 'mode': mode, 'issuer': issuer,
                                  'authPort': auth_port, 'targetPort': target_port, **params})
        result = e.run_command(['java', '--class-path', str(libraries / '*'),
                               str(self.root / 'scripts/harness/NotificationIngressProbe.java'), str(parameters)],
                              self.root, 120, diagnostic_path=self.dir / ('notification-probe-' + parameters.stem + '-diagnostic.json'))
        return json.loads(next(line for line in reversed(result.splitlines()) if line.startswith('{')))

    @staticmethod
    def event(tenant, project, user, event_id=None, producer='issue-service'):
        return {'id': event_id or str(uuid.uuid4()), 'scopeKind': 'TENANT', 'tenantId': tenant, 'scopeId': tenant,
                'aggregateType': 'ISSUE', 'aggregateId': str(uuid.uuid4()), 'eventType': 'IssueCreated',
                'payload': {'issueId': str(uuid.uuid4()), 'issueKey': 'INB-1', 'projectId': project,
                            'reporterId': user, 'summary': 'Owned private title'},
                'requestId': 'owned-notification-fixture', 'occurredAt': t.instant(),
                'producerService': producer, 'schemaVersion': '2'}

    def publish(self, event, **params):
        return self.probe('publish', params.pop('issuer', event['producerService']), tenant=event['tenantId'],
                          eventJson=json.dumps(event), **params)

    def flag(self, actor, key, enabled, version):
        e.require(key in ('INBOX', 'EMAIL', 'TELEGRAM'), 'Unknown fixture flag')
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) SELECT key,%d,value_type,'%s'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions WHERE key='%s';" % (version, 'true' if enabled else 'false', actor, key))

    def admin_preference_reads(self, owner, tenant, ordinary, prefs):
        before = ordinary.expect('GET', prefs, 200).json()
        nonmember = TenantRenameLocal.user(self, 'notification-nonmember@harness.invalid', 'GLOBAL_ADMIN')
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % owner)
        selections = []
        for actor in (owner, nonmember):
            session = TenantRenameLocal.web_client(self, actor, assurance='ADMIN_EMAIL_MFA')
            selected = session.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant},
                                      {'Idempotency-Key': str(uuid.uuid4())}).json()
            e.require(selected['administrative'], 'Настройки проверены вне административной сессии')
            selections.append(selected)
        owned, foreign = selections
        own = e.Http(self.state['origin'], owned['accessToken'])
        other = e.Http(self.state['origin'], foreign['accessToken'])
        e.require(own.expect('GET', prefs, 200).json() == before, 'Настройки владельца изменились')
        other.expect('GET', prefs, 403)
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.notification_preferences WHERE user_id='%s';" % nonmember).strip() == '0',
                  'Отказ создал настройки для пользователя без членства')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, nonmember))
        other.expect('GET', prefs, 200)
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, nonmember))
        other.expect('GET', prefs, 403)
        refreshed = e.Http(self.state['origin']).expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
            {'refreshToken': owned['refreshToken']}, {'Idempotency-Key': str(uuid.uuid4())}).json()
        after = e.Http(self.state['origin'], refreshed['accessToken']).expect('GET', prefs, 200).json()
        e.require(after == before, 'Обновление сессии изменило чтение настроек владельца')

    def seed_notification_recipient(self):
        member = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','inbox@harness.invalid','Owned Inbox','ACTIVE','USER');" % member)
        return member

    def seed_notification_project(self, tenant, owner, member):
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        project = str(uuid.uuid4())
        self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by) VALUES('%s','%s','INB','Owned inbox','%s');INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','MEMBER','%s',1);" % (tenant, project, owner, tenant, project, member, owner))
        return project

    def scenarios(self):
        owner, owners = self.seed()
        member = self.seed_notification_recipient()
        clients, projects = [], []
        for tenant, _ in owners:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            project = self.seed_notification_project(tenant, owner, member)
            client, _ = self.member_client(tenant, member, 1)
            clients.append(client); projects.append(project)
        a, b = [item[0] for item in owners]
        first, second = clients
        # Named scope for the worker scenario; independent of publish call order/replays.
        self.notification_fixture = {'tenant_a': a, 'tenant_b': b, 'project_b': projects[1], 'recipient': member}
        prefs = '/api/v1/users/me/notification-preferences'
        inbox = '/api/v1/notifications'
        for (tenant, _), client, project in zip(owners, clients, projects):
            client.timeout = 90
            t.wait_protected_read(client, prefs, 200, timeout=120)
            # До первой публикации проверяем холодные primary/RPC только чтением.
            wait_notification_dependencies(client, tenant, project)
        self.probe('contact', 'notification-service', user=member, purpose='NOTIFICATION_CONTACT',
                   expectedEmail='inbox@harness.invalid')
        e.require(first.expect('GET', prefs, 200).json()['inAppEnabled'], 'Default inbox disabled')
        event_a, event_b = self.event(a, projects[0], member), self.event(b, projects[1], member)
        admitted = self.publish(event_a)
        e.require(admitted['inbox'] == 1 and admitted['deliveries'] == 1, 'Ordinary default channels differ')
        self.publish(event_b)
        view_a, view_b = first.expect('GET', inbox, 200).json(), second.expect('GET', inbox, 200).json()
        e.require(view_a['unreadCount'] == view_b['unreadCount'] == 1, 'Company count mismatch')
        e.require(view_a['items'][0]['tenantId'] == a and view_b['items'][0]['tenantId'] == b, 'Ambiguous tenant links')
        first.expect('PATCH', inbox + '/' + view_b['items'][0]['id'] + '/read', 404)
        first.expect('POST', inbox + '/read-all', 200)
        e.require(second.expect('GET', inbox, 200).json()['unreadCount'] == 1, 'A read-all changed B')
        before_b = second.expect('GET', prefs, 200).json()
        first.expect('PATCH', prefs, 200, {'inAppEnabled': False, 'emailEnabled': False})
        e.require(second.expect('GET', prefs, 200).json() == before_b, 'A opt-out changed B')
        skipped_event = self.event(a, projects[0], member)
        skipped = self.publish(skipped_event)
        e.require(skipped['inbox'] == skipped['deliveries'] == 0, 'Opt-out created hidden inbox or pending mail')
        first.expect('PATCH', prefs, 200, {'inAppEnabled': True, 'emailEnabled': True})
        e.require(self.publish(skipped_event) == skipped, 'Replay backfilled an off interval')
        concurrent_event = self.event(a, projects[0], member)
        with ThreadPoolExecutor(max_workers=2) as workers:
            replies = list(workers.map(lambda _: self.publish(concurrent_event), range(2)))
        e.require(replies[0] == replies[1], 'Concurrent replay changed receipt')
        conflict = json.loads(json.dumps(concurrent_event)); conflict['payload']['summary'] = 'Changed semantic body'
        self.publish(conflict, expectedStatus='ALREADY_EXISTS')
        self.publish(self.event(a, projects[0], member), purpose='outbox', expectedStatus='PERMISSION_DENIED')
        self.publish(self.event(a, projects[0], member), issuer='project-service', expectedStatus='PERMISSION_DENIED')
        self.probe('contact', 'notification-service', user=member, purpose='outbox', expectedStatus='PERMISSION_DENIED')
        self.probe('contact', 'issue-service', user=member, purpose='NOTIFICATION_CONTACT', expectedStatus='PERMISSION_DENIED')
        self.probe('contact', 'notification-service', user=member, purpose='NOTIFICATION_CONTACT',
                   scopes=['notifications:contact', 'read'], expectedStatus='PERMISSION_DENIED')
        claims = json.loads(base64.urlsafe_b64decode(first.token.split('.')[1] + '=='))
        self.probe('forgedPreferences', 'api-gateway', user=member, tenant=a, credential=claims['sid'], expectedEmail='inbox@harness.invalid')
        self.sql('auth_db', "UPDATE taska.users SET email='inbox-current@harness.invalid' WHERE id='%s';" % member)
        self.probe('forgedPreferences', 'api-gateway', user=member, tenant=a, credential=claims['sid'], expectedEmail='inbox-current@harness.invalid')
        version = self.probe('contact', 'notification-service', user=member, purpose='NOTIFICATION_CONTACT', expectedEmail='inbox-current@harness.invalid')
        e.require(version['version'] == '2', 'Auth contact version did not advance')
        self.sql('auth_db', "UPDATE taska.users SET contact_version=1 WHERE id='%s';" % member)
        e.require(self.probe('contact', 'notification-service', user=member, purpose='NOTIFICATION_CONTACT')['version'] == '2',
                  'Auth contact version was reset through a plain update')
        # Revoke only our fixture's private source edge; no primary fallback or partial receipt.
        original_edges = self.snapshot['edges']
        count_before = self.sql('notification_db', "SELECT count(*) FROM taska.processed_events;").strip()
        try:
            with self.lock:
                self.snapshot['edges'] = [edge for edge in original_edges
                    if edge['rpc'] != 'ru.taska.b2b.v1.NotificationContactService/Read']
            self.refresh()
            self.publish(self.event(a, projects[0], member), expectedStatus='UNAVAILABLE')
            e.require(self.sql('notification_db', "SELECT count(*) FROM taska.processed_events;").strip() == count_before,
                      'Missing current contact source admitted a receipt')
        finally:
            with self.lock:
                self.snapshot['edges'] = original_edges
            self.refresh()
        self.sql('project_db', "DELETE FROM taska.project_members WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';" % (a, projects[0], member))
        hidden = first.expect('GET', inbox + '?pageSize=1', 200).json()
        e.require(hidden['items'] == [] and hidden['unreadCount'] == 0, 'Revoked project leaked before page/count')
        e.require(first.expect('POST', inbox + '/read-all', 200).json()['updatedCount'] == 0, 'Revoked project changed rows')
        self.publish(self.event(a, projects[0], member))
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.notifications WHERE tenant_id='%s' AND user_id='%s';" % (a, member)).strip() == '2', 'Removed member received new data')
        # First admission provisions current contact even when no account/TG row exists yet.
        fresh_user = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','fresh-inbox@harness.invalid','Fresh inbox fixture','ACTIVE','USER');" % fresh_user)
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (b, fresh_user))
        self.sql('project_db', "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','MEMBER','%s',1);" % (b, projects[1], fresh_user, owner))
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.account_notification_settings WHERE user_id='%s';" % fresh_user).strip() == '0', 'Fresh contact fixture was already provisioned')
        fresh = self.publish(self.event(b, projects[1], fresh_user))
        e.require(fresh['inbox'] == fresh['deliveries'] == 1, 'Absent Telegram binding suppressed inbox/email admission')
        # Mandatory notices ignore ordinary opt-out/global switches and freeze one admission.
        owner_client = owners[0][1]
        t.wait_protected_read(owner_client, prefs, 200)
        owner_client.expect('PATCH', prefs, 200, {'inAppEnabled': False, 'emailEnabled': False})
        for flag in ('INBOX', 'EMAIL', 'TELEGRAM'):
            self.flag(owner, flag, False, 2)
        notice_id = str(uuid.uuid4())
        mandatory = self.probe('owner', 'billing-service', tenant=a, user=owner, eventId=notice_id)
        e.require(mandatory['inbox'] == mandatory['deliveries'] == 1, 'Mandatory channels followed ordinary opt-out')
        e.require(self.probe('owner', 'billing-service', tenant=a, user=owner, eventId=notice_id) == mandatory, 'Owner notice duplicated')
        self.probe('owner', 'issue-service', tenant=a, user=owner, eventId=str(uuid.uuid4()), expectedStatus='PERMISSION_DENIED')
        self.probe('owner', 'billing-service', tenant=a, user=member, eventId=str(uuid.uuid4()), expectedStatus='PERMISSION_DENIED')
        self.sql('notification_db', "UPDATE taska.notification_delivery_requests SET status='FAILED' WHERE tenant_id='%s' AND source_event_id='%s';" % (a, notice_id))
        e.require(owner_client.expect('GET', inbox, 200).json()['unreadCount'] == 1, 'Email failure removed mandatory inbox')
        self.sql('tenant_db', "UPDATE taska.tenants SET owner_id='%s',version=version+1 WHERE id='%s';" % (member, a))
        e.require(owner_client.expect('GET', inbox, 200).json()['unreadCount'] == 0, 'Former owner retained closed financial notice')
        self.probe('owner', 'billing-service', tenant=a, user=owner, eventId=str(uuid.uuid4()), expectedStatus='PERMISSION_DENIED')
        e.require(self.probe('owner', 'billing-service', tenant=a, user=owner, eventId=notice_id) == mandatory, 'Frozen replay exposed a new notice')
        account_event = {'id': str(uuid.uuid4()), 'scopeKind': 'GLOBAL_USER', 'tenantId': None, 'scopeId': member,
                         'aggregateType': 'USER', 'aggregateId': member, 'eventType': 'PersonalAccessTokenCreated',
                         'payload': {'userId': member, 'email': 'stale@harness.invalid', 'token': 'must-never-persist'},
                         'requestId': 'owned-security', 'occurredAt': t.instant(), 'producerService': 'auth-service', 'schemaVersion': '2'}
        security = self.probe('account', 'auth-service', eventJson=json.dumps(account_event))
        e.require(security['inbox'] == security['deliveries'] == 1, 'Security notice followed ordinary flags')
        e.require(self.probe('account', 'auth-service', eventJson=json.dumps(account_event)) == security, 'Account security duplicated')
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.account_notifications WHERE body LIKE '%must-never-persist%';").strip() == '0', 'Security payload persisted secrets')
        # Global Telegram challenge/binding never changes either company's saved choices.
        global_client = AccountProfileLocal.global_client(self, member)
        saved_b = second.expect('GET', prefs, 200).json()
        link = second.expect('POST', '/api/v1/users/me/telegram/link', 200).json()
        token = link['url'].split('start=', 1)[1]
        update = {'update_id': 1, 'message': {'message_id': 1, 'chat': {'id': 1234567, 'type': 'private'},
                  'from': {'id': 1234567, 'is_bot': False, 'username': 'owned_fixture'}, 'text': '/start ' + token}}
        e.Http(self.state['origin']).expect('POST', '/api/v1/integrations/telegram/webhook', 200, update,
                                          {'X-Telegram-Bot-Api-Secret-Token': self.webhook_secret})
        confirmed = global_client.expect('POST', '/api/v1/users/me/telegram/confirm', 200, {'linkId': link['linkId']}).json()
        e.require(confirmed['telegramStatus'] == 'CONNECTED' and not confirmed['telegramEnabled'], 'Global binding opted in company')
        after_b = second.expect('GET', prefs, 200).json()
        e.require(after_b['inAppEnabled'] == saved_b['inAppEnabled'] and after_b['emailEnabled'] == saved_b['emailEnabled']
                  and after_b['telegramEnabled'] == saved_b['telegramEnabled'], 'Global confirmation changed tenant choices')
        global_client.expect('DELETE', '/api/v1/users/me/telegram', 200)
        global_client.expect('POST', '/api/v1/users/me/telegram/link', 200)
        second.expect('DELETE', '/api/v1/users/me/telegram', 200)
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.account_message_deliveries WHERE status='DELIVERED';").strip() == '0', 'Admission was reported as network delivery')
        self.admin_preference_reads(owner, b, owners[1][1], prefs)
        return {'tenantInboxAndReadAll': 'PASS', 'tenantPreferencesAndNoBackfill': 'PASS', 'concurrentDedupAndConflict': 'PASS',
                'currentProjectRevocation': 'PASS', 'signedSourcePurposeAndContact': 'PASS', 'currentContactAndVersion': 'PASS', 'primaryOutagePreservesState': 'PASS',
                'mandatoryOwnerAndEmailFailure': 'PASS', 'separateAccountSecurity': 'PASS', 'globalTelegramBinding': 'PASS', 'bothWebSessionKinds': 'PASS', 'firstRecipientWithoutTelegram': 'PASS',
                'selectedAdminPreferencesRequireMembership': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='notification-inbox', local_cls=NotificationInboxLocal)
