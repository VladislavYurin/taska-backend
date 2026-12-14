"""Проверка TAS-335 на собственном контуре REST, mTLS, PostgreSQL и SMTP."""

import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import secrets
import tempfile
import time
from urllib.parse import urlencode
import uuid

import e2e as e
import trusted_rpc_e2e as t
from notification_delivery_e2e import NotificationDeliveryLocal


class InvitationAdmissionLocal(NotificationDeliveryLocal):
    modules = ('auth-service', 'tenant-service', 'billing-service', 'project-service',
               'notification-service', 'api-gateway')
    join_url = 'https://app.harness.invalid/join'

    def __init__(self, *args):
        super().__init__(*args)
        self.invitation_secret = base64.b64encode(secrets.token_bytes(32)).decode()
        self.mailbox_key = secrets.token_urlsafe(32)

    def compose(self, *args, timeout=600, input_text=None):
        if self.compose_file.exists() and args and args[0] in ('create', 'up'):
            config = json.loads(self.compose_file.read_text())
            services = config['services']
            if 'fake-smtp' in services and not services['fake-smtp'].get('environment'):
                services['fake-smtp']['environment'] = {'OWNED_MAILBOX_KEY': self.mailbox_key}
                e.private_json(self.compose_file, config)
        return super().compose(*args, timeout=timeout, input_text=input_text)

    def start_applications(self):
        for name in self.modules:
            self.refresh()
            self.compose('cp', str(self.public / 'trust.json'), name + ':/run/trust/trust.json')
            self.compose('up', '-d', '--no-deps', name, timeout=180)
            self.wait_ready('http://' + self.compose('port', name, '8080').strip())

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['JAVA_TOOL_OPTIONS'] = '-XX:ActiveProcessorCount=2'
        if name == 'tenant-service':
            props['taska.tenant.invitation-secret'] = self.invitation_secret
        if name == 'notification-service':
            props['notification.native-delivery.invitation-join-url'] = self.join_url

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        prefix = 'ru.taska.b2b.v1.'
        for method, action in [('ListTenantInvitations', 'listTenantInvitations'),
                               ('CreateTenantInvitation', 'createTenantInvitation')]:
            self.edge('api-gateway', 'tenant-service', prefix + 'TenantService/' + method, action,
                      ['WEB_TENANT'], ['read', 'write'])
        routes = [
            ('tenant-service', 'auth-service', 'InvitationAccountService/Find',
             'findInvitationAccount', 'invitation:resolve', 'membership'),
            ('tenant-service', 'project-service', 'InvitationProjectService/Validate',
             'validateInvitationProjects', 'invitation:projects', 'membership'),
            ('tenant-service', 'notification-service', 'NotificationDeliveryService/EnqueueTenantPrivate',
             'enqueueTenantPrivateDelivery', 'notifications:publish', 'NOTIFICATION_INGEST'),
            ('tenant-service', 'notification-service', 'NotificationDeliveryService/ReadTenantInvitationDelivery',
             'readTenantInvitationDelivery', 'notifications:receipt', 'NOTIFICATION_INGEST'),
            ('notification-service', 'tenant-service', 'PrivateDeliverySourceService/Prepare',
             'preparePrivateNotificationDelivery', 'notifications:prepare', 'NOTIFICATION_DELIVERY'),
        ]
        for issuer, audience, rpc, action, scope, purpose in routes:
            self.edge(issuer, audience, prefix + rpc, action, ['SERVICE'], [scope], purpose)
        self.refresh()

    @staticmethod
    def headers():
        return {'Idempotency-Key': str(uuid.uuid4())}

    @staticmethod
    def invitation(email, *grants):
        return {'email': email, 'role': 'MEMBER', 'projectGrants': list(grants)}

    def counts(self):
        return self.sql('tenant_db', """
            SELECT (SELECT count(*) FROM taska.tenant_invitations),
                   (SELECT count(*) FROM taska.invitation_project_grants),
                   (SELECT count(*) FROM taska.quota_reservations WHERE resource='SEAT'),
                   (SELECT count(*) FROM taska.invitation_private_dispatch);
            """).strip()

    def scenarios(self):
        initial_assertions = e.ASSERTIONS
        actor, ((tenant, admin), (foreign, other_admin)) = self.seed()
        for company in (tenant, foreign):
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';
                """ % company)
        # В первой компании оставляем ровно два места сверх владельца и обычного участника.
        member = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES"
                 " ('%s','member@harness.invalid','Участник','ACTIVE','USER');" % member)
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES"
                 " ('%s','%s','MEMBER','ACTIVE'),('%s','%s','MEMBER','SUSPENDED');"
                 % (tenant, member, tenant, uuid.uuid4()))
        ordinary, _ = self.member_client(tenant, member, 1)
        own_project, foreign_project = str(uuid.uuid4()), str(uuid.uuid4())
        for company, project in ((tenant, own_project), (foreign, foreign_project)):
            self.sql('project_db', """INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by)
                VALUES('%s','%s','INV','Проект приглашения','%s');""" % (company, project, actor))
        path, other_path = ['/api/v1/tenants/' + company + '/invitations' for company in (tenant, foreign)]
        for client, route in ((admin, path), (other_admin, other_path)):
            client.timeout = 45
            t.wait_protected_read(client, route, 200)
        same_email = 'new@harness.invalid'
        draft = self.invitation('  NEW@harness.invalid  ', {'projectId': own_project, 'role': 'VIEWER'})
        before = self.counts()
        ordinary.expect('GET', path, 403)
        denied = ordinary.request('POST', path, draft, self.headers())
        if denied.status != 403:
            body = denied.json()
            details = body.get('details', {})
            reason = {key: value for key, value in {
                'code': body.get('code'), 'field': details.get('field'),
            }.items() if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9._-]{1,80}', value)}
            raise e.Failure('Отказ обычному участнику: HTTP ' + str(denied.status) + ' ' + str(reason))
        other_admin.expect('GET', path, 403)
        conflict = admin.expect('POST', path, 409, self.invitation('member@harness.invalid'), self.headers())
        e.require('MEMBER_ALREADY_EXISTS' in conflict.json().get('reasons', []),
                  'Ответ не объясняет конфликт членства')
        unavailable = admin.expect('POST', path, 400, self.invitation(same_email,
            {'projectId': foreign_project, 'role': 'ADMIN'}), self.headers()).json()
        e.require(any(item.get('field') == 'projectGrants.projectId'
                      for item in unavailable.get('violations', [])), 'Не указано поле чужого проекта')
        e.require(unavailable['details']['projectIds'] == foreign_project,
                  'Ответ должен называть только недоступные запрошенные проекты')
        invalid = admin.expect('POST', path, 400, self.invitation('invalid'), self.headers()).json()
        e.require(invalid['violations'][0]['field'] == 'email' and invalid['details']['violation'] == 'FORMAT',
                  'Ошибка формата адреса не привязана к полю')
        repeated = dict(draft, projectGrants=draft['projectGrants'] * 2)
        duplicate = admin.expect('POST', path, 400, repeated, self.headers()).json()
        e.require(duplicate['reasons'] == ['INVITATION_PROJECT_DUPLICATE'], 'Не выделен повтор проекта')
        e.require(self.counts() == before, 'Отказ оставил записи')

        key = self.headers()
        def create(_):
            return e.Http(admin.origin, admin.token, timeout=45).expect('POST', path, 201, draft, key).json()
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, replay = list(pool.map(create, range(2)))
        e.require(first == replay and first['email'] == same_email and first['projectGrants'] == draft['projectGrants'],
                  'Повтор изменил результат или потерял выбранную роль проекта')
        e.require((datetime.fromisoformat(first['resendAvailableAt'].replace('Z', '+00:00'))
                   - datetime.fromisoformat(first['issuedAt'].replace('Z', '+00:00'))).total_seconds() == 60,
                  'При выпуске должно действовать минутное ожидание')
        e.require(self.counts() == '1|1|1|1', 'Конкурентные повторы создали дополнительные записи')
        e.require((datetime.fromisoformat(first['expiresAt'].replace("Z", "+00:00")) - datetime.fromisoformat(first['issuedAt'].replace("Z", "+00:00")))
                  .total_seconds() == 604800, 'Срок по умолчанию отличается от семи суток')
        e.require(not {'token', 'tokenHash', 'secretRef', 'reservationId'} & first.keys(),
                  'Публичный ответ содержит служебные поля')
        conflict = admin.expect('POST', path, 409, draft, self.headers()).json()
        e.require('INVITATION_ALREADY_PENDING' in conflict.get('reasons', []), 'Причина дубликата потеряна')
        admin.expect('POST', path, 409, self.invitation('another@harness.invalid'), key)
        second_scope = other_admin.expect('POST', other_path, 201, self.invitation(same_email), self.headers()).json()
        e.require(second_scope['id'] != first['id'] and second_scope['tenantId'] == foreign,
                  'Другой tenant унаследовал приглашение')

        self.set_config('INVITATIONS', 'false', 2, actor)
        before = self.counts()
        admin.expect('POST', path, 403, self.invitation('off@harness.invalid'), self.headers())
        e.require(admin.expect('POST', path, 201, draft, key).json() == first and self.counts() == before,
                  'Флаг отменил принятый запрос или записал отклонённый')
        self.set_config('INVITATIONS', 'true', 3, actor)
        self.set_config('INVITATION_TTL_SECONDS', '86400', 2, actor)

        # Уронить запись последнего эффекта после резерва и строк приглашения.
        self.sql('tenant_db', """CREATE FUNCTION taska.fail_owned_invitation_dispatch() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned invitation rollback'; END $$;
            CREATE TRIGGER owned_invitation_rollback BEFORE INSERT ON taska.invitation_private_dispatch
            FOR EACH ROW EXECUTE FUNCTION taska.fail_owned_invitation_dispatch();""")
        rolled_back = self.invitation('rollback@harness.invalid')
        rollback_key = self.headers()
        try:
            other_admin.expect('POST', other_path, 500, rolled_back, rollback_key)
        finally:
            self.sql('tenant_db', 'DROP TRIGGER owned_invitation_rollback ON taska.invitation_private_dispatch;'
                     'DROP FUNCTION taska.fail_owned_invitation_dispatch();')
        e.require(self.counts() == before, 'Неудачная доставка оставила приглашение или резерв')
        retried = other_admin.expect('POST', other_path, 201, rolled_back, rollback_key).json()
        e.require(other_admin.expect('POST', other_path, 201, rolled_back, rollback_key).json() == retried
                  and self.counts() == '3|1|3|3', 'Повтор после отката не сохранил один резерв')

        def last_slot(i):
            return e.Http(admin.origin, admin.token, timeout=45).request(
                'POST', path, self.invitation('last-%d@harness.invalid' % i), self.headers())
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(last_slot, range(2)))
        e.require(sorted(r.status for r in outcomes) == [201, 422], 'Два запроса заняли последнее место')
        newer = next(r.json() for r in outcomes if r.status == 201)
        e.require(next(r.json() for r in outcomes if r.status == 422).get('code') == 'QUOTA_EXCEEDED',
                  'Потерян код квоты')
        e.require((datetime.fromisoformat(newer['expiresAt'].replace("Z", "+00:00")) - datetime.fromisoformat(newer['issuedAt'].replace("Z", "+00:00")))
                  .total_seconds() == 86400 and self.counts() == '4|1|4|4',
                  'Смена TTL или гонка повредила записи')
        page = admin.expect('GET', path + '?limit=1', 200).json()
        e.require(page['items'] == [newer], 'Порядок списка приглашений неверен')
        query = urlencode({'limit': 1, 'cursor': page['nextCursor']})
        e.require(admin.expect('GET', path + '?' + query, 200).json()['items'] == [first],
                  'Продолжение списка изменило первый срок или пропустило приглашение')
        other_admin.expect('GET', other_path + '?' + query, 400)
        admin.expect('GET', path + '?state=PENDING&' + query, 400)
        filtered = admin.expect('GET', path + '?state=PENDING&limit=1', 200).json()
        e.require(filtered['items'] == [newer], 'Фильтр нарушил порядок списка')
        admin.expect('GET', path + '?state=EXPIRED&' + urlencode({'cursor': filtered['nextCursor']}), 400)
        e.require(admin.expect('GET', path + '?state=EXPIRED', 200).json()['items'] == [],
                  'Ожидающие приглашения попали в просроченные')

        self.verify_delivery(tenant, first['id'], same_email)
        deadline = time.monotonic() + 40
        while True:
            invitations = admin.expect('GET', path, 200).json()['items']
            sent = next(item for item in invitations if item['id'] == first['id'])
            if sent.get('lastSentAt'):
                e.require(sent['lastSentAt'] >= sent['issuedAt'], 'Время отправки раньше выпуска')
                break
            if time.monotonic() >= deadline:
                raise e.Failure('В списке нет времени подтверждённой отправки')
            time.sleep(2)
        e.require(admin.expect('POST', path, 201, draft, key).json() == sent,
                  'Повтор выпуска потерял время доставки')
        self.verify_late_receipt(second_scope['id'])
        self.sql('tenant_db', """UPDATE taska.tenant_memberships SET version=version+1
                 WHERE tenant_id='%s' AND user_id='%s';""" % (tenant, actor))
        refreshed, _ = self.member_client(tenant, actor, 2)
        refreshed.expect('GET', path, 200)
        stale_cursor = refreshed.expect('GET', path + '?' + query, 400).json()
        e.require(stale_cursor.get('code') == 'VALIDATION_FAILED',
                  'Курсор прежней версии участника не вернул ошибку валидации')
        return {'assertions': e.ASSERTIONS - initial_assertions, 'aclAndTenantIsolation': 'PASS',
                'atomicReservationAndConcurrentRetries': 'PASS', 'flagAndTtl': 'PASS',
                'pagination': 'PASS', 'privateSmtpDelivery': 'PASS'}

    def verify_late_receipt(self, invitation):
        queued = "SELECT count(*) FROM taska.invitation_email_deliveries WHERE identity_id='%s';" % invitation
        deadline = time.monotonic() + 40
        while self.sql('notification_db', queued).strip() != '1':
            if time.monotonic() >= deadline:
                raise e.Failure('Квитанция для проверки срока не появилась')
            time.sleep(2)
        self.sql('notification_db', """UPDATE taska.invitation_email_deliveries
                 SET status='DELIVERED',updated_at=expires_at WHERE identity_id='%s';""" % invitation)
        receipt = self.sql('notification_db', """SELECT status,(updated_at=expires_at)::text
                         FROM taska.invitation_email_deliveries WHERE identity_id='%s';""" % invitation)
        e.require(receipt.strip() == 'DELIVERED|true', 'Тестовая квитанция не помечена как поздняя доставка')
        deadline = time.monotonic() + 45
        query = """SELECT (delivery_finished_at IS NOT NULL)::text || '|' || (sent_at IS NULL)::text
                   FROM taska.invitation_private_dispatch WHERE invitation_id='%s';""" % invitation
        while self.sql('tenant_db', query).strip() != 'true|true':
            if time.monotonic() >= deadline:
                raise e.Failure('Поздняя квитанция не завершила событие без отметки отправки')
            time.sleep(2)

    def set_config(self, key, value, version, actor):
        self.sql('tenant_db', """INSERT INTO taska.platform_configuration_versions
            (key,version,value_type,value,effective_at,changed_by,created_at)
            SELECT key,%d,value_type,'%s'::jsonb,now(),'%s',now() FROM taska.platform_configuration_definitions WHERE key='%s';
            """ % (version, value, actor, key))

    def verify_delivery(self, tenant, invitation, address):
        deadline = time.monotonic() + 50
        query = "SELECT status FROM taska.invitation_email_deliveries WHERE identity_id='%s';" % invitation
        while not self.sql('notification_db', query).strip():
            if time.monotonic() >= deadline:
                raise e.Failure('Постановка закрытого письма не завершилась')
            time.sleep(1)
        self.run_worker(tenant)
        e.require(self.sql('notification_db', query).strip() == 'DELIVERED', 'Письмо не принято SMTP')
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        messages = mailbox.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
        name = self.sql('tenant_db', "SELECT name FROM taska.tenants WHERE id='%s';" % tenant).strip()
        e.require(any(address in msg['to'] and msg['htmlAlternative'] and name in msg['body'] and 'Expires at:' in msg['body']
                      and tenant not in msg['body'] for msg in messages), 'Не передано название компании')
        tokens = [match.group(0) for msg in messages if address in msg['to']
                  for match in re.finditer(r'tki_[A-Za-z0-9_-]+', msg['body'])]
        e.require(len(tokens) == 1, 'Не найден единственный токен адресата в почте')
        digest = hashlib.sha256(tokens[0].encode()).hexdigest()
        e.require(self.sql('tenant_db', "SELECT encode(token_hash,'hex') FROM taska.tenant_invitations"
                  " WHERE id='%s';" % invitation).strip() == digest, 'Токен почты не соответствует хешу')
        self.run_worker(tenant)
        e.require(len(mailbox.expect('GET', '/messages', 200,
                  headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()) == len(messages),
                  'Worker повторно отправил доставленное письмо')


def invitation_store(root):
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-tenant-invitation-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='tenant-invitation-admission', local_cls=InvitationAdmissionLocal,
           store_factory=invitation_store)
