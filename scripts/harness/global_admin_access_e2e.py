"""TAS-345, TAS-602 и TAS-607: доступ глобального администратора через native REST."""
import json
import uuid
import e2e as e
import trusted_rpc_e2e as t
from account_avatar_e2e import AccountAvatarLocal, AvatarStorage
from notification_inbox_e2e import NotificationInboxLocal
from tenant_management_e2e import TenantManagementLocal
from tenant_tokens_e2e import TenantTokensLocal
from owned_runtime import OwnedRuntime

class GlobalAdminAccessLocal(OwnedRuntime, AvatarStorage, TenantManagementLocal, NotificationInboxLocal, TenantTokensLocal):
    modules = NotificationInboxLocal.modules

    def configure_container(self, name, service):
        super().configure_container(name, service)
        # Профиль относится только к восьми собственным тестовым JVM на Docker 4 ГБ.
        service['environment']['MALLOC_ARENA_MAX'] = '2'
        service['environment']['JAVA_TOOL_OPTIONS'] = (
            '-Xms32m -Xmx96m -XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1 '
            '-XX:MaxDirectMemorySize=32m -XX:MetaspaceSize=96m '
            '-XX:ReservedCodeCacheSize=32m -XX:+UseSerialGC -Xss512k')

    def start_applications(self):
        self.install_runtime()
        NotificationInboxLocal.start_applications(self)
        self.verify_runtime_permissions()

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('auth-service', 'tenant-service',
            'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
            'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('api-gateway', 'tenant-service',
            'ru.taska.b2b.v1.TenantService/ListAdministrativeTenants',
            'listAdministrativeTenants', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        account_actions = {
            'getUserProfile', 'updateMyProfile', 'createAvatarUploadUrl', 'confirmAvatarUpload',
            'deleteMyAvatar', 'getMyPasswordState', 'requestAccountEmailChange',
            'confirmAccountEmailChange', 'resendAccountEmailChange',
        }
        routes = json.loads((self.root / 'grpc-common-lib/src/main/resources/security/rpc-route-policies.json').read_text())
        for route in routes['routes']:
            if route['action'] in account_actions:
                self.edge('api-gateway', 'auth-service', route['rpc'], route['action'],
                          ['WEB_TENANT'], ['read', 'write'])
        self.edge('api-gateway', 'auth-service',
            'ru.taska.oauth.v1.ConnectedAppsService/ListConnectedApps',
            'listConnectedApps', ['WEB_TENANT'], ['read', 'write'])
        self.refresh()
        self.prepare_avatar_storage()

    def owner_inbox(self, owner, nonmember, actor, nonmember_id, tenant, foreign):
        ids = [str(uuid.uuid4()) for _ in range(4)]
        rows = ((tenant, actor, ids[0]), (tenant, actor, ids[1]),
                (tenant, nonmember_id, ids[2]), (foreign, actor, ids[3]))
        for company, user, notification in rows:
            self.sql('notification_db', """
                INSERT INTO taska.notifications(tenant_id,id,user_id,notification_type,title,purpose,
                                                source_event_id,producer_service)
                VALUES('%s','%s','%s','BILLING_NOTICE','Owned fixture','MANDATORY','%s','billing-service')
                """ % (company, notification, user, uuid.uuid4()))
        inbox = '/api/v1/notifications'
        prefs = '/api/v1/users/me/notification-preferences'
        scoped = owner.expect('GET', inbox, 200).json()
        e.require({row['id'] for row in scoped['items']} == set(ids[:2])
                  and scoped['unreadCount'] == 2, 'Inbox содержит чужие строки или неверное число непрочитанных')
        nonmember.expect('GET', inbox, 403)
        nonmember.expect('PATCH', inbox + '/' + ids[2] + '/read', 403)
        nonmember.expect('POST', inbox + '/read-all', 403)
        nonmember.expect('PATCH', prefs, 403, {'emailEnabled': False})
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.notification_preferences WHERE user_id='%s';"
                           % nonmember_id).strip() == '0', 'Отказ сохранил настройки неактивного участника')
        for notification in ids[2:]:
            owner.expect('PATCH', inbox + '/' + notification + '/read', 404)
        for _ in range(2):
            owner.expect('PATCH', inbox + '/' + ids[0] + '/read', 200)
        e.require(owner.expect('GET', inbox, 200).json()['unreadCount'] == 1, 'Отметка собственных уведомлений потеряна')
        owner.expect('POST', inbox + '/read-all', 200)
        e.require(self.sql('notification_db', """
            SELECT count(*) FROM taska.notifications WHERE id IN ('%s','%s') AND read_at IS NULL
            """ % tuple(ids[2:])).strip() == '2', 'Отметка изменила чужие строки')
        changed = owner.expect('PATCH', prefs, 200, {'emailEnabled': False}).json()
        e.require(changed['emailEnabled'] is False, 'Настройки владельца не сохранены')

    def owner_profile(self, owner, actor):
        self.set_upload_flag(actor, True, 2)
        e.require(AccountAvatarLocal.wait_upload_policy(self, owner)['allowed'], 'S3 недоступен владельцу')
        owner.expect('PATCH', self.profile, 200, {'displayName': 'Owner after MFA'})
        image = AccountAvatarLocal.upload_with_ticket(self, owner, self.png)[0]
        owner.expect('POST', self.avatar + '/confirm', 200, image)
        profile = owner.expect('GET', self.profile, 200).json()
        e.require(profile['displayName'] == 'Owner after MFA'
                  and self.s3('GET', profile['avatar']['downloadUrl'], (200,)) == self.png,
                  'Владелец не прочитал собственное имя и фото')
        e.require(profile.get('passwordSet') is False, 'Состояние пароля не прочитано из Auth')
        email_changes = '/api/v1/account/email-changes'
        challenge = str(uuid.uuid4())
        requests = ((email_changes, {'newEmail': 'updated@harness.invalid'}),
                    (email_changes + '/confirm', {'challengeId': challenge, 'code': '12345678'}),
                    (email_changes + '/' + challenge + '/resend', None))
        for path, body in requests:
            refusal = owner.expect('POST', path, 403, body, self.headers()).json()
            e.require(refusal['code'] == 'OPERATOR_REQUIRED', 'Пропала причина операторского отказа')
        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.email_change_challenges WHERE user_id='%s';"
                           % actor).strip() == '0', 'Операторский отказ создал заявку')

    def owner_telegram(self, owner):
        base = '/api/v1/users/me/telegram'
        preferences = '/api/v1/users/me/notification-preferences'
        before = owner.expect('GET', preferences, 200).json()
        link = owner.expect('POST', base + '/link', 200).json()
        pin = link['url'].split('start=', 1)[1]
        update = {
            'update_id': 7,
            'message': {'message_id': 7, 'chat': {'id': 112233, 'type': 'private'},
                        'from': {'id': 112233, 'is_bot': False, 'username': 'owned_fixture'},
                        'text': '/start ' + pin},
        }
        e.Http(self.state['origin']).expect('POST', '/api/v1/integrations/telegram/webhook', 200, update,
                                          {'X-Telegram-Bot-Api-Secret-Token': self.webhook_secret})
        linked = owner.expect('POST', base + '/confirm', 200, {'linkId': link['linkId']}).json()
        e.require(linked['telegramStatus'] == 'CONNECTED', 'Владелец не подтвердил привязку Telegram')
        owner.expect('DELETE', base, 200)
        after = owner.expect('GET', preferences, 200).json()
        for setting in ('inAppEnabled', 'emailEnabled', 'telegramEnabled'):
            e.require(after[setting] == before[setting], 'Привязка изменила настройки компании')
        e.require(after['telegramStatus'] != 'CONNECTED', 'Удаление не отключило Telegram')

    def owner_tokens(self, own_admin, actor, tenant, foreign, nonmember):
        selected = own_admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                    {'tenantId': tenant}, self.headers()).json()
        owner = e.Http(self.state['origin'], selected['accessToken'])
        inactive = nonmember.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                    {'tenantId': tenant}, self.headers()).json()
        inactive_client = e.Http(self.state['origin'], inactive['accessToken'])
        path = '/api/v1/account/tenant-tokens'
        payload = {'tenantId': tenant, 'name': 'Owned TAS-607', 'scopes': ['read'], 'expiresInDays': 30}
        key = self.headers()
        before = self.count()
        inactive_client.expect('POST', path, 403, payload, self.headers())
        owner.expect('POST', path, 403, dict(payload, tenantId=foreign), self.headers())
        denial = owner.expect('POST', path, 403, payload, key).json()
        hint = self.action(self.capabilities(owner, tenant), 'pat.create')
        e.require(hint['allowed'] is False and 'FREE_PERSONAL_API_TOKENS' in hint['disabledFlags'],
                  'Capabilities не вернул причину запрета выпуска')
        e.require(denial['code'] == 'CAPABILITY_DISABLED' and self.count() == before,
                  'Административная сессия обошла ограничения выпуска')
        TenantTokensLocal.flag(self, actor, 'FREE_PERSONAL_API_TOKENS', True, 2)
        e.require(self.action(self.capabilities(owner, tenant), 'pat.create')['allowed'] is True,
                  'Capabilities запретил разрешённый выпуск токена владельца')
        created = owner.expect('POST', path, 201, payload, key).json()
        replay = owner.expect('POST', path, 201, payload, key).json()
        metadata = created['metadata']
        e.require(replay == created and metadata['tenantId'] == tenant and self.count() == before + 1,
                  'Выпуск потерял привязку к компании или идемпотентность')
        token_path = '/api/v1/users/me/access-tokens'
        e.require(any(row['id'] == metadata['id'] for row in owner.expect('GET', token_path, 200).json()['items']),
                  'Собственный токен не появился в списке')
        owner.expect('DELETE', token_path + '/' + metadata['id'], 204)
        owner.expect('DELETE', token_path + '/' + metadata['id'], 204)
        e.require(owner.expect('GET', token_path, 200).json()['items'] == [], 'Отозванный токен остался активным')
        return owner

    def board_reads(self, client, project_path):
        client.expect('GET', project_path + '/context', 200)
        client.expect('GET', project_path + '/board?issueType=TASK', 200)

    def owner_reads(self, credentials, project_path, tenant):
        client = e.Http(self.state['origin'], credentials['accessToken'])
        self.board_reads(client, project_path)
        entitlement = client.expect('GET', '/api/v1/tenants/' + tenant + '/billing/entitlement', 200).json()
        e.require(entitlement['tenantId'] == tenant, 'Тариф получен для чужой компании')
        for path_suffix in ('access-tokens', 'connected-apps'):
            data = client.expect('GET', '/api/v1/users/me/' + path_suffix, 200).json()
            e.require(data['items'] == [], 'Пустой личный список содержит посторонние записи')

    def scenarios(self):
        initial = e.ASSERTIONS
        actor, clients = self.seed()
        tenant, owner = clients[0]
        foreign, other = clients[1]
        root = '/api/v1/tenants/' + tenant
        for company, client in clients:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % company)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % company)
        # Actuator и каталог не устанавливают все ленивые mTLS/control-каналы.
        # Повтор допустим только здесь, для чтения до проверяемых бизнес-команд.
        before_readiness = self.counts()
        readiness = [t.wait_protected_read(owner, root + suffix, 200)
                     for suffix in ('/members', '/capabilities', '/quotas', '/billing/entitlement')]
        e.require(self.counts() == before_readiness, 'Read readiness changed domain/outbox state')
        admin_id = self.user('global-administrator@harness.invalid', 'GLOBAL_ADMIN')
        weak = self.web_client(admin_id)
        admin = self.web_client(admin_id, assurance='ADMIN_EMAIL_MFA')
        ordinary = self.web_client(actor)
        t.wait_protected_read(admin, '/api/v1/tenants', 200)
        ordinary.expect('GET', '/api/v1/admin/tenants', 403)
        weak.expect('GET', '/api/v1/admin/tenants', 403)
        catalog = admin.expect('GET', '/api/v1/admin/tenants?limit=1', 200).json()
        e.require(len(catalog['items']) == 1 and catalog.get('nextCursor'), 'Admin catalog pagination missing')
        e.require('membership' not in catalog['items'][0], 'Admin catalog fabricated membership')
        weak.expect('POST', '/api/v1/auth/tenant-sessions', 403, {'tenantId': tenant}, self.headers())
        key = self.headers()
        selected = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, key).json()
        replay = admin.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, key).json()
        e.require(selected['administrative'] and self.same_session_receipt(replay, selected), 'Administrative selection/replay failed')
        current = e.Http(self.state['origin'], selected['accessToken'])
        current.timeout = 60
        current.expect('GET', root, 200)
        current.expect('GET', root + '/members', 200)
        current.expect('GET', root + '/billing/entitlement', 403)
        e.require(owner.expect('GET', root + '/billing/entitlement', 200).json()['tenantId'] == tenant,
                  'Чтение тарифа обычным владельцем изменилось')
        e.require(current.request('GET', '/api/v1/tenants/' + foreign + '/members').status in (401,403), 'Selected target escaped')
        e.require(current.request('GET', root, headers={'X-Tenant-Id': foreign}).status in (401,403), 'Header switched target')
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,created_by,reason_code,created_at) VALUES('%s','OWNER_PAUSE','00000000-0000-4000-8000-000000000001',true,1,'%s','OWNER_PAUSE',now());" % (tenant, actor))
        # Business bypass must preserve the actual financial snapshot and restriction rows.
        financial = self.sql('billing_db', "SELECT jsonb_agg(to_jsonb(s) ORDER BY tenant_id)::text FROM taska.subscriptions s;").strip()
        create_key = {'Idempotency-Key': str(uuid.uuid4())}
        payload = {'projectKey': 'ADM', 'name': 'Administrative project'}
        project = current.expect('POST', '/api/v1/projects', 201, payload, create_key).json()['id']
        e.require(current.expect('POST', '/api/v1/projects', 201, payload, create_key).json()['id'] == project, 'Project replay duplicated')
        path = '/api/v1/projects/' + project
        current.expect('GET', path, 200)
        self.ready_workflow(current, project)
        self.board_reads(current, path)
        outsider_id = self.user('admin-project-outsider@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (foreign, outsider_id))
        outsider, _ = self.member_client(foreign, outsider_id, 1)
        e.require(outsider.request('GET', path + '/context').status in (403, 404),
                  'Пользователь другой компании прочитал контекст')
        current.expect('POST', '/api/v1/projects', 201,
            {'projectKey': 'OVER', 'name': 'Honest over-quota usage'},
            {'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.sql('tenant_db', "SELECT used||'/'||reserved FROM taska.quota_counters WHERE tenant_id='%s' AND resource='PROJECT';" % tenant).strip() == '2/0', 'Administrative bypass hid usage or leaked reservation')
        quotas = current.expect('GET', root + '/quotas', 200).json()
        project_quota = next(q for q in quotas['quotas'] if q['kind'] == 'PROJECT')
        e.require(int(project_quota['used']) > int(project_quota['limit']), 'Over-quota usage was not reported honestly')
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,created_by,reason_code,created_at) VALUES('%s','PLATFORM_BLOCK','00000000-0000-4000-8000-000000000002',true,1,'%s','PLATFORM_BLOCK',now());" % (tenant, actor))
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) SELECT key,2,value_type,'false'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions WHERE key IN ('PROJECT_CREATION','WORKFLOW_CONFIGURATION','ISSUE_TYPE_CONFIGURATION','READ_WHILE_RESTRICTED');" % actor)
        current.expect('PATCH', path, 200, {'name': 'Current admin bypasses disabled flags'})
        current.expect('GET', path + '/workflows', 200)
        owner.expect('GET', path, 403)
        task = current.expect('POST', path + '/issues', 201,
            {'issueType': 'TASK', 'summary': 'Admin without membership', 'description': 'Owned administrative fixture', 'priority': 'MEDIUM'},
            {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
        current.expect('GET', '/api/v1/issues/' + task, 200)
        current.expect('GET', root + '/quotas', 200)
        current.expect('GET', root + '/capabilities', 200)
        member = self.user('admin-target-member@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        listed = current.expect('GET', root + '/members', 200).json()
        membership = next(m for m in listed['items'] if m['userId'] == member)
        current.expect('PATCH', root + '/members/' + member + '/role', 200,
            {'role':'TENANT_ADMIN'}, self.headers(membership['version']))
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_memberships WHERE user_id='%s';" % admin_id).strip() == '0', 'Admin was enrolled as member')
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_members WHERE tenant_id='%s' AND user_id='%s';" % (tenant, admin_id)).strip() == '0', 'Administrative creation minted a project role')
        e.require(self.sql('billing_db', "SELECT jsonb_agg(to_jsonb(s) ORDER BY tenant_id)::text FROM taska.subscriptions s;").strip() == financial, 'Business bypass fabricated finance')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_restrictions WHERE tenant_id='%s' AND active;" % tenant).strip() == '2', 'Bypass removed blocking reason')
        e.require(int(self.sql('tenant_db', "SELECT count(*) FROM taska.administrative_request_audit WHERE tenant_id='%s' AND actor_id='%s' AND result='SUCCEEDED';" % (tenant, admin_id)).strip()) > 0, 'Tenant request audit lost the real actor')
        e.require(int(self.sql('tenant_db', "SELECT count(*) FROM taska.administrative_request_audit WHERE tenant_id='%s' AND actor_id='%s' AND action='getTenantCapabilities' AND result='SUCCEEDED';" % (tenant, admin_id)).strip()) > 0, 'Capabilities audit did not inherit the verified context')
        e.require(int(self.sql('project_db', "SELECT count(*) FROM taska.project_authorization_audit WHERE actor_id='%s';" % admin_id).strip()) > 0, 'Actual admin project audit missing')
        public = e.Http(self.state['origin'])
        refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
            {'refreshToken': selected['refreshToken']}, self.headers()).json()
        e.require(refreshed['administrative'], 'Refresh lost administrative session identity')
        refreshed_admin = e.Http(self.state['origin'], refreshed['accessToken'])
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, admin_id))
        refreshed_admin.expect('GET', root + '/billing/entitlement', 200)
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, admin_id))
        refreshed_admin.expect('GET', root + '/billing/entitlement', 403)
        refreshed_admin.expect('GET', '/api/v1/notifications', 403)
        refreshed_admin.expect('POST', '/api/v1/notifications/read-all', 403)
        self.board_reads(refreshed_admin, path)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % admin_id)
        e.require(current.request('GET', path).status in (401,403), 'Revoked global role retained access')
        e.require(public.request('POST', '/api/v1/auth/web-sessions/refresh',
            {'refreshToken': refreshed['refreshToken']}, self.headers()).status in (401,403),
            'Revoked global role retained administrative refresh')
        admin.expect('GET', '/api/v1/admin/tenants', 403)
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % actor)
        own_admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        own_selection = own_admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                         {'tenantId': tenant}, self.headers()).json()
        e.require(own_selection['administrative'], 'Владелец потерял административный канал')
        self.owner_reads(own_selection, path, tenant)
        own_selected = e.Http(self.state['origin'], own_selection['accessToken'])
        for path_suffix in ('access-tokens', 'connected-apps'):
            refused = own_selected.request('GET', '/api/v1/users/me/' + path_suffix, headers={'X-Tenant-Id': foreign})
            e.require(refused.status in (401, 403), 'Подмена компании не закрыла личный список')
        nonmember_id = self.user('owner-operations-nonmember@harness.invalid', 'GLOBAL_ADMIN')
        inactive_admin = self.web_client(nonmember_id, assurance='ADMIN_EMAIL_MFA')
        inactive = inactive_admin.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                         {'tenantId': tenant}, self.headers()).json()
        inactive_client = e.Http(self.state['origin'], inactive['accessToken'])
        self.owner_inbox(own_selected, inactive_client, actor, nonmember_id, tenant, foreign)
        self.owner_profile(own_selected, actor)
        self.owner_telegram(own_selected)
        own_refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                                      {'refreshToken': own_selection['refreshToken']}, self.headers()).json()
        self.owner_reads(own_refreshed, path, tenant)
        renewed = e.Http(self.state['origin'], own_refreshed['accessToken'])
        profile = renewed.expect('GET', self.profile, 200).json()
        e.require(profile['displayName'] == 'Owner after MFA'
                  and self.s3('GET', profile['avatar']['downloadUrl'], (200,)) == self.png,
                  'Обновлённая сессия не прочитала изменённый профиль')
        e.require(renewed.expect('GET', '/api/v1/notifications', 200).json()['unreadCount'] == 0
                  and renewed.expect('GET', '/api/v1/users/me/notification-preferences', 200).json()['emailEnabled'] is False,
                  'Обновлённая сессия потеряла отметки или настройки')
        e.require(renewed.expect('PATCH', '/api/v1/users/me/notification-preferences', 200,
                                 {'emailEnabled': True}).json()['emailEnabled'] is True,
                  'Refresh запретил поправить собственные настройки')
        renewed.expect('DELETE', self.avatar, 204)
        e.require(renewed.expect('GET', self.profile, 200).json().get('avatar') is None,
                  'Фото осталось после удаления')
        # Вторая компания не участвует в сценарии ограничений платформы выше.
        runtime_owner = self.owner_tokens(own_admin, actor, foreign, tenant, inactive_admin)
        # После повышения GLOBAL_ADMIN прежняя PASSWORD-сессия закономерно требует MFA.
        self.verify_runtime_security(runtime_owner, foreign)
        return {'currentRoleMfaAndSelectedTarget':'PASS', 'nonMemberProjectIssueWorkflow':'PASS',
            'membershipAndQuotaReads':'PASS', 'honestFinanceRestrictionsAndAudit':'PASS',
            'administrativeBoardAndOwnerReads':'PASS', 'administrativeSessionMembershipRevocation':'PASS',
            'ownerSelectedNotificationReadWrite':'PASS',
            'ownerSelectedProfileAvatarAndRefresh':'PASS',
            'ownerSelectedBoundTokenIssueAndRevoke':'PASS',
            'ownerSelectedPasswordEmailAndTelegram':'PASS',
            'runtimeRotationRevokeOutage':'PASS', 'testCount': e.ASSERTIONS - initial,
            'protectedReadinessAttempts': readiness,
            'scope':'Owned fixture sessions; actual MFA delivery/enrollment is covered by TAS-481.'}

if __name__ == '__main__':
    t.main(scenario='global-admin-access', local_cls=GlobalAdminAccessLocal)
