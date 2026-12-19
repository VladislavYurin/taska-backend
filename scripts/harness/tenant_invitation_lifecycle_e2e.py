"""TAS-339. Повторная отправка, отзыв и истечение через REST и тестовый SMTP."""

from concurrent.futures import ThreadPoolExecutor
import re
import secrets
import time
import uuid
from urllib.parse import urlencode

import e2e as e
import trusted_rpc_e2e as t
from tenant_invitation_acceptance_e2e import InvitationAcceptanceLocal
from tenant_invitation_admission_e2e import invitation_store
from tenant_rename_e2e import TenantRenameLocal


class InvitationLifecycleLocal(InvitationAcceptanceLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'tenant-service':
            props['taska.tenant.invitation-expiry-poll-ms'] = '500'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        prefix = 'ru.taska.b2b.v1.'
        self.edge('tenant-service', 'tenant-service', prefix + 'TenantInvitationLifecycle/Expire',
                  'expireTenantInvitation', ['SERVICE'], ['invitation:expire'], 'INVITATION_LIFECYCLE')
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['read', 'write'])
        for method, action in (
                ('ResendTenantInvitation', 'resendTenantInvitation'),
                ('RevokeTenantInvitation', 'revokeTenantInvitation'),
                ('SetTenantMemberRole', 'setTenantMemberRole'),
                ('LeaveTenant', 'leaveTenant')):
            self.edge('api-gateway', 'tenant-service', prefix + 'TenantService/' + method,
                      action, ['WEB_TENANT', 'WEB_GLOBAL'], ['read', 'write'])
        self.refresh()

    def queue(self, admin, tenant, address):
        path = '/api/v1/tenants/' + tenant + '/invitations'
        return admin.expect('POST', path, 201, self.invitation(address), self.headers()).json()

    def delivery_count(self, invitation, count):
        deadline = time.monotonic() + 55
        query = """
            SELECT count(*) FROM taska.invitation_email_deliveries WHERE identity_id='%s';
            """ % invitation
        while int(self.sql('notification_db', query).strip()) < count:
            if time.monotonic() >= deadline:
                raise e.Failure('Закрытые сообщения не дошли до почтовой очереди')
            time.sleep(1)

    def emails(self, address):
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        messages = mailbox.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
        return [match.group(1) for msg in messages if address in msg['to']
                for match in re.finditer(re.escape(self.join_url) + r'\?token=(tki_[A-Za-z0-9_-]{86})\b',
                                         msg['body'])]

    def quota(self, invitation):
        return self.sql('tenant_db', """
            SELECT i.state,r.state,r.fence,i.version FROM taska.tenant_invitations i
            JOIN taska.quota_reservations r ON r.tenant_id=i.tenant_id AND r.id=i.reservation_id
            WHERE i.id='%s';""" % invitation).strip()

    def allow_resend(self, invitation):
        self.sql('tenant_db', "UPDATE taska.tenant_invitations SET issued_at=now()-interval '61 seconds'"
                 " WHERE id='%s';" % invitation)

    def resume_registration_after_resend(self, admin, tenant, public, accept, preview):
        address = 'registration-resend@harness.invalid'
        invitation, original = self.issue(admin, tenant, address)
        details = {'token': original, 'displayName': 'Приглашённый участник',
                   'password': 'Aa!9' + secrets.token_hex(18), 'termsAccepted': True}
        self.sql('tenant_db', """
            CREATE FUNCTION taska.reject_owned_resend_acceptance() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RETURN NULL; END $$;
            CREATE TRIGGER owned_resend_acceptance BEFORE UPDATE OF state ON taska.tenant_invitations
            FOR EACH ROW WHEN (NEW.state='ACCEPTED')
            EXECUTE FUNCTION taska.reject_owned_resend_acceptance();
            """)
        try:
            public.expect('POST', accept, 422, details, self.headers())
            pending = self.sql('auth_db', """
                SELECT u.id FROM taska.users u JOIN taska.tenant_invitation_registration_grants g
                    ON g.used_user_id=u.id WHERE g.invitation_id='%s' AND u.status='INVITED';
                """ % invitation).strip()
            e.require(bool(pending) and self.quota(invitation) == 'PENDING|ACTIVE|1|1',
                      'Сбой приёма не оставил ожидающую регистрацию и резерв')
        finally:
            self.sql('tenant_db', """
                DROP TRIGGER owned_resend_acceptance ON taska.tenant_invitations;
                DROP FUNCTION taska.reject_owned_resend_acceptance();
                """)
        self.allow_resend(invitation)
        route = '/api/v1/tenants/' + tenant + '/invitations/' + invitation + '/resend'
        admin.expect('POST', route, 200, headers=self.headers())
        self.delivery_count(invitation, 2)
        self.run_worker(tenant)
        rotated = [token for token in self.emails(address) if token != original]
        e.require(len(rotated) == 1, 'Новая версия приглашения не доставлена')
        public.expect('POST', preview, 404, {'token': original}, self.headers())
        e.require(public.expect('POST', preview, 200, {'token': rotated[0]}, self.headers())
                  .json()['requiresAccount'] is False,
                  'Повторная отправка потребовала входа в аккаунт INVITED')
        accepted = public.expect('POST', accept, 200, dict(details, token=rotated[0]), self.headers()).json()
        e.require(accepted['membership']['userId'] == pending
                  and self.quota(invitation) == 'ACCEPTED|COMMITTED|1|3',
                  'Продолжение сменило аккаунт или повторно израсходовало резерв')

    def scenarios(self):
        start = e.ASSERTIONS
        actor, ((tenant, admin), (foreign, external)) = self.seed()
        for company, client in ((tenant, admin), (foreign, external)):
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';""" % company)
            t.wait_protected_read(client, '/api/v1/tenants/' + company + '/invitations', 200)
        base = '/api/v1/tenants/' + tenant + '/invitations/'
        preview = '/api/v1/tenant-invitations/preview'
        accept = '/api/v1/tenant-invitations/accept'
        public = e.Http(admin.origin, timeout=30)

        address = 'rotated@harness.invalid'
        _, recipient = self.create_account(address)
        rotated, first_token = self.issue(admin, tenant, address)
        resource = base + rotated
        resend = resource + '/resend'
        admin.timeout = 35
        key = self.headers()
        cooldown = admin.expect('POST', resend, 429, headers=key)
        e.require(cooldown.json().get('code') == 'RATE_LIMITED'
                  and any(k.lower() == 'retry-after' and int(v) > 0 for k, v in cooldown.headers.items()),
                  'Повторная отправка не вернула интервал')
        external.expect('POST', resend, 403, headers=self.headers())
        self.allow_resend(rotated)
        flag_recipient_address = 'accepted-with-creation-disabled@harness.invalid'
        flag_recipient, flag_client = self.create_account(flag_recipient_address)
        _, flag_token = self.issue(external, foreign, flag_recipient_address)
        self.set_config('INVITATIONS', 'false', 2, actor)
        admin.expect('POST', resend, 403, headers=self.headers())
        public.expect('POST', preview, 200, {'token': first_token}, self.headers())
        e.require(flag_client.expect('POST', accept, 200, {'token': flag_token}, self.headers())
                  .json()['membership']['userId'] == flag_recipient,
                  'Запрет выпуска закрыл приём уже выпущенного приглашения')
        quota_query = "SELECT used||'|'||reserved FROM taska.quota_counters WHERE tenant_id='%s' AND resource='SEAT';" % tenant
        before = self.sql('tenant_db', quota_query).strip()
        admin.expect('POST', base[:-1], 403, self.invitation('creation-disabled@harness.invalid'), self.headers())
        e.require(self.sql('tenant_db', quota_query).strip() == before,
                  'Запрещённый выпуск изменил счётчик мест')
        self.set_config('INVITATIONS', 'true', 3, actor)
        original = next(row for row in admin.expect('GET', base[:-1], 200).json()['items']
                        if row['id'] == rotated)
        def resend_once(_):
            return e.Http(admin.origin, admin.token, timeout=35).expect(
                'POST', resend, 200, headers=key).json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            sent, replayed = list(pool.map(resend_once, range(2)))
        e.require(sent == replayed and sent['version'] == '2'
                  and sent['resendAvailableAt'] != original['resendAvailableAt']
                  and sent['expiresAt'] == original['expiresAt'] and sent['issuedAt'] == original['issuedAt']
                  and self.quota(rotated) == 'PENDING|ACTIVE|1|2',
                  'Ротация изменила срок, версию повтора или резерв')
        self.delivery_count(rotated, 2)
        self.run_worker(tenant)
        tokens = self.emails(address)
        e.require(len(tokens) == 2 and tokens[0] != tokens[1], 'Ротация не сформировала новую закрытую ссылку')
        public.expect('POST', preview, 404, {'token': first_token}, self.headers())
        recipient.expect('POST', accept, 404, {'token': first_token}, self.headers())
        public.expect('POST', preview, 200, {'token': tokens[-1]}, self.headers())
        admin.expect('DELETE', resource, 428, headers=self.headers())
        admin.expect('DELETE', resource, 412, headers=dict(self.headers(), **{'If-Match': '"1"'}))
        revoke = dict(self.headers(), **{'If-Match': '"2"'})
        before = self.quota(rotated)
        self.restriction(tenant, actor, 'PLATFORM_BLOCK')
        for method, url, headers in (('DELETE', resource, revoke), ('POST', resend, self.headers())):
            denied = admin.expect(method, url, 403, headers=headers).json()
            e.require(denied['code'] == 'READ_ONLY' and denied['reasons'] == ['PLATFORM_BLOCK'],
                      'Blocked invitation command returned another reason')
        e.require(self.quota(rotated) == before, 'Blocked command changed a reserved seat')
        self.restriction(tenant, actor, 'PLATFORM_BLOCK', False)
        self.restriction(tenant, actor, 'NONPAYMENT')
        admin.expect('DELETE', resource, 204, headers=revoke)
        self.restriction(tenant, actor, 'NONPAYMENT', False)
        self.compose('restart', 'tenant-service', timeout=60)
        self.wait_ready('http://' + self.compose('port', 'tenant-service', '8080').strip())
        t.wait_protected_read(admin, base[:-1], 200)
        admin.expect('DELETE', resource, 204, headers=revoke)
        e.require(self.quota(rotated) == 'REVOKED|RELEASED|2|3',
                  'Повтор после перезапуска изменил резерв отзыва')
        public.expect('POST', preview, 404, {'token': tokens[-1]}, self.headers())

        original_key = self.headers()
        offer = self.invitation('late@harness.invalid')
        deferred = admin.expect('POST', base[:-1], 201, offer, original_key).json()
        late = deferred['id']
        self.delivery_count(late, 1)
        self.allow_resend(late)
        deferred = admin.expect('POST', base[:-1], 201, offer, original_key).json()
        admin.expect('POST', base + late + '/resend', 200, headers=self.headers())
        self.delivery_count(late, 2)
        self.run_worker(tenant)
        e.require(len(self.emails('late@harness.invalid')) == 1
                  and self.sql('notification_db', """
                      SELECT count(*) FROM taska.invitation_email_deliveries
                      WHERE identity_id='%s' AND status='CANCELLED';""" % late).strip() == '1',
                  'Обработчик отправил письмо по устаревшей версии')
        admin.expect('DELETE', base + late, 204, headers=dict(self.headers(), **{'If-Match': '"2"'}))
        current = admin.expect('POST', base[:-1], 201, offer, original_key).json()
        e.require(current['id'] == deferred['id'] and current['version'] == '3'
                  and current['state'] == 'REVOKED' and 'resendAvailableAt' not in current
                  and self.quota(late) == 'REVOKED|RELEASED|2|3',
                  'Повтор выпуска изменил исходную квитанцию или оживил отозванное приглашение')

        expired, expiry_token = self.issue(admin, tenant, 'expiry@harness.invalid')
        self.restriction(tenant, actor, 'OWNER_PAUSE')
        self.sql('tenant_db', """
            UPDATE taska.tenant_invitations SET issued_at=now()-interval '2 hours',
                expires_at=now()-interval '1 hour' WHERE id='%s';
            UPDATE taska.invitation_private_dispatch SET expiry_retry_at=clock_timestamp()
                WHERE invitation_id='%s';""" % (expired, expired))
        deadline = time.monotonic() + 55
        while self.quota(expired) != 'EXPIRED|EXPIRED|2|2':
            if time.monotonic() >= deadline:
                raise e.Failure('Истечение во время паузы не вернуло резерв')
            time.sleep(1)
        self.restriction(tenant, actor, 'OWNER_PAUSE', False)
        public.expect('POST', preview, 422, {'token': expiry_token}, self.headers())
        expired_page = admin.expect('GET', base[:-1] + '?state=EXPIRED&limit=1', 200).json()
        e.require([row['id'] for row in expired_page['items']] == [expired]
                  and admin.expect('GET', base[:-1] + '?state=PENDING', 200).json()['items'] == [],
                  'Просроченная строка потерялась при фильтрации до пагинации')

        inviter, _ = self.create_account('delegated@harness.invalid')
        self.sql('tenant_db', """INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                VALUES('%s','%s','TENANT_ADMIN','ACTIVE');""" % (tenant, inviter))
        delegate, _ = self.member_client(tenant, inviter, 1)
        _, invitee = self.create_account('accepted@harness.invalid')
        accepted, accepted_token = self.issue(delegate, tenant, 'accepted@harness.invalid')
        invitee.expect('POST', accept, 200, {'token': accepted_token}, self.headers())
        pending, pending_token = self.issue(delegate, tenant, 'pending@harness.invalid')
        unaffected = self.queue(external, foreign, 'other-company@harness.invalid')['id']
        query = '?state=PENDING&state=EXPIRED'
        combined = admin.expect('GET', base[:-1] + query + '&limit=1', 200).json()
        e.require([(row['id'], row['state']) for row in combined['items']] == [(pending, 'PENDING')],
                  'Первое ожидающее приглашение потерялось при фильтрации')
        cursor = urlencode({'limit': 1, 'cursor': combined['nextCursor']})
        continuation = admin.expect('GET', base[:-1] + '?state=EXPIRED&state=PENDING&' + cursor, 200).json()
        e.require([(row['id'], row['state']) for row in continuation['items']] == [(expired, 'EXPIRED')]
                  and not continuation.get('nextCursor'),
                  'Объединённый фильтр вернул лишние приглашения или потерял истёкшее')
        admin.expect('GET', base[:-1] + '?state=PENDING&' + cursor, 400)
        delegate.expect('GET', base[:-1] + query + '&' + cursor, 400)
        external.expect('GET', '/api/v1/tenants/' + foreign + '/invitations' + query + '&' + cursor, 400)
        for malformed in ('?state=REVOKED', '?state=PENDING&state=PENDING', '?state=PENDING&state='):
            admin.expect('GET', base[:-1] + malformed, 400)
        e.require(self.quota(pending) == 'PENDING|ACTIVE|1|1'
                  and self.quota(expired) == 'EXPIRED|EXPIRED|2|2',
                  'Запросы списка изменили приглашение или резерв')

        admin.expect('PATCH', '/api/v1/tenants/' + tenant + '/members/' + inviter + '/role', 200,
                     {'role': 'MEMBER'}, dict(self.headers(), **{'If-Match': '"1"'}))
        e.require(self.quota(pending) == 'REVOKED|RELEASED|2|2'
                  and self.quota(accepted) == 'ACCEPTED|COMMITTED|1|2'
                  and self.quota(unaffected) == 'PENDING|ACTIVE|1|1',
                  'Понижение роли изменило чужую компанию или уже принятое приглашение')
        public.expect('POST', preview, 404, {'token': pending_token}, self.headers())
        admin.expect('PATCH', '/api/v1/tenants/' + tenant + '/members/' + inviter + '/role', 200,
                     {'role': 'TENANT_ADMIN'}, dict(self.headers(), **{'If-Match': '"2"'}))
        public.expect('POST', preview, 404, {'token': pending_token}, self.headers())
        delegate, _ = self.member_client(tenant, inviter, 3)
        exiting, exiting_token = self.issue(delegate, tenant, 'exiting@harness.invalid')
        delegate.expect('POST', '/api/v1/tenants/' + tenant + '/leave', 202,
                        {'confirmed': True}, self.headers())
        e.require(self.quota(exiting) == 'REVOKED|RELEASED|2|2'
                  and self.quota(accepted) == 'ACCEPTED|COMMITTED|1|2',
                  'Выход администратора изменил принятые приглашения или оставил ожидающий резерв')
        public.expect('POST', preview, 404, {'token': exiting_token}, self.headers())

        _, racer = self.create_account('racer@harness.invalid')
        raced, race_token = self.issue(admin, tenant, 'racer@harness.invalid')
        self.allow_resend(raced)
        with ThreadPoolExecutor(max_workers=3) as pool:
            accept_result = pool.submit(racer.request, 'POST', accept, {'token': race_token}, self.headers())
            revoke_result = pool.submit(admin.request, 'DELETE', base + raced,
                                        headers=dict(self.headers(), **{'If-Match': '"1"'}))
            resend_result = pool.submit(admin.request, 'POST', base + raced + '/resend',
                                        headers=self.headers())
            outcomes = accept_result.result().status, revoke_result.result().status, resend_result.result().status
        successes = [index for index, status in enumerate(outcomes) if 200 <= status < 300]
        e.require(len(successes) == 1, f'В гонке ожидался один успешный переход, получено {outcomes}')
        winner = successes[0]
        committed_state = ('ACCEPTED|COMMITTED|1|2', 'REVOKED|RELEASED|2|2', 'PENDING|ACTIVE|1|2')
        success_codes = (200, 204, 200)
        rejection_codes = ({404, 409}, {404, 409, 412}, {404, 409, 429})
        e.require(outcomes[winner] == success_codes[winner]
                  and all(status in rejection_codes[index] for index, status in enumerate(outcomes)
                          if index != winner)
                  and self.quota(raced) == committed_state[winner],
                  f'Переход и резерв приглашения разошлись после гонки, ответы {outcomes}')

        platform_id = TenantRenameLocal.user(self, 'platform@harness.invalid', 'GLOBAL_ADMIN')
        weak = TenantRenameLocal.web_client(self, platform_id)
        operator = TenantRenameLocal.web_client(self, platform_id, assurance='ADMIN_EMAIL_MFA')
        foreign_resource = '/api/v1/tenants/' + foreign + '/invitations/' + unaffected
        operator_revoke = dict(self.headers(), **{'If-Match': '"1"'})
        weak.expect('DELETE', foreign_resource, 403, headers=operator_revoke)
        operator.expect('DELETE', foreign_resource, 204, headers=operator_revoke)
        e.require(self.quota(unaffected) == 'REVOKED|RELEASED|2|2',
                  'Операция с подтверждённой административной сессией не вернула резерв')
        self.resume_registration_after_resend(admin, tenant, public, accept, preview)
        return {'assertions': e.ASSERTIONS - start, 'rotationAndCooldown': 'PASS',
                'pendingRegistrationAfterResend': 'PASS',
                'revokeAndExpiry': 'PASS', 'inviterDemotionAndLeave': 'PASS', 'combinedStatePagination': 'PASS',
                'tenantIsolation': 'PASS',
                'acceptResendRevokeRace': 'PASS', 'lateDelivery': 'PASS', 'administrativeScope': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='tenant-invitation-lifecycle',
           local_cls=InvitationLifecycleLocal, store_factory=invitation_store)
