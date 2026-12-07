"""TAS-328: публичный вход, native RPC, PostgreSQL и изолированная доставка SMTP."""
from concurrent.futures import ThreadPoolExecutor
import secrets
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from notification_delivery_e2e import NotificationDeliveryLocal


class AdminEmailMfaLocal(NotificationDeliveryLocal):
    start = '/api/v1/auth/web-sessions'
    mfa = '/api/v1/auth/mfa/challenges/'

    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)

    def smtp_environment(self):
        return {'TASKA_TEST_MFA_MAILBOX_KEY': self.mailbox_key}

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'notification-service':
            props['notification.native-delivery.scheduler-enabled'] = 'true'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('auth-service', 'notification-service',
                  'ru.taska.b2b.v1.NotificationDeliveryService/EnqueueAccountPrivate',
                  'enqueueAccountPrivateDelivery', ['SERVICE'], ['notifications:publish'],
                  'NOTIFICATION_INGEST', 'NONE')
        self.edge('notification-service', 'auth-service',
                  'ru.taska.b2b.v1.PrivateDeliverySourceService/Prepare',
                  'preparePrivateNotificationDelivery', ['SERVICE'], ['notifications:prepare'],
                  'NOTIFICATION_DELIVERY', 'NONE')
        session_scopes = ['tenants:select', 'tenants:create', 'account:read', 'account:write']
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], session_scopes, mode='NONE')
        for method, action in (('GetUserProfile', 'getUserProfile'), ('GetUserDetailsByIds', 'getUserDetailsByIds')):
            self.edge('api-gateway', 'auth-service', 'ru.taska.profile.v1.ProfileService/' + method,
                      action, ['WEB_GLOBAL'], session_scopes, mode='NONE')
        self.refresh()

    def user(self, label, admin=True, verified=True):
        actor = str(uuid.uuid4())
        email = label + '@harness.invalid'
        password = secrets.token_hex(18)
        role = 'GLOBAL_ADMIN' if admin else 'USER'
        verified_at = 'now()' if verified else 'NULL'
        self.sql('auth_db', f"""
            INSERT INTO taska.users(id,email,display_name,status,global_role,email_verified_at)
            VALUES('{actor}','{email}','Owned MFA','ACTIVE','{role}',{verified_at});
            INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo)
            VALUES('{actor}','PASSWORD',crypt('{password}',gen_salt('bf')),'BCRYPT');
            """)
        return actor, {'email': email, 'password': password}

    def wait_mail(self, mailbox, recipient, count):
        deadline = time.monotonic() + 70
        while time.monotonic() < deadline:
            response = mailbox.request('GET', '/mfa', headers={'X-Owned-Mailbox': self.mailbox_key})
            if response.status == 200:
                messages = [m for m in response.json() if m['recipient'] == recipient]
                if len(messages) >= count:
                    return messages[count - 1]['code']
            time.sleep(0.5)
        raise e.Failure('Изолированное почтовое сообщение с кодом не доставлено')

    @staticmethod
    def mutation_headers():
        return {'Idempotency-Key': str(uuid.uuid4())}

    def sessions(self, actor):
        return int(self.sql('auth_db', "SELECT count(*) FROM taska.web_sessions WHERE user_id='%s'" % actor).strip())

    def start_during_delivery_outage(self, client, credentials, headers):
        with self.lock:
            edge = next(x for x in self.snapshot['edges']
                        if x['issuer'] == 'auth-service'
                        and x['rpc'].endswith('/EnqueueAccountPrivate'))
            self.snapshot['edges'].remove(edge)
        try:
            self.refresh()
            challenge = client.expect('POST', self.start, 200, credentials, headers).json()
            challenge_id = str(uuid.UUID(challenge['challengeId']))
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                event = self.sql('auth_db', """
                    SELECT event_id FROM taska.confirmation_challenges
                    WHERE id='%s' AND enqueue_after>clock_timestamp()
                    """ % challenge_id).strip()
                if event:
                    return challenge, event
                time.sleep(0.5)
            raise e.Failure('Отказ доверенного канала не оставил доставку на повтор')
        finally:
            with self.lock:
                self.snapshot['edges'].append(edge)
            self.refresh()

    def scenarios(self):
        client = e.Http(self.state['origin'], timeout=20)
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        ordinary, ordinary_pass = self.user('owned-mfa-member', admin=False)
        unverified, unverified_pass = self.user('owned-mfa-unverified', verified=False)
        admin, admin_pass = self.user('owned-mfa-admin')
        # Обычный флаг почты не управляет сообщениями безопасности.
        self.flag(admin, 'EMAIL', False, 2)
        ordinary_result = client.expect('POST', self.start, 200, ordinary_pass, self.mutation_headers()).json()
        e.require(ordinary_result.get('accessToken') and not ordinary_result['mfaVerified']
                  and self.sessions(ordinary) == 1, 'Обычная веб-сессия потребовала MFA')
        denied = client.expect('POST', self.start, 403, unverified_pass, self.mutation_headers()).json()
        e.require(denied.get('details', {}).get('code') == 'MFA_DESTINATION_UNVERIFIED'
                  and self.sessions(unverified) == 0, 'Неподтверждённый адрес допущен к MFA')
        invalid_password = dict(admin_pass, password=secrets.token_hex(18))
        client.expect('POST', self.start, 401, invalid_password, self.mutation_headers())
        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.confirmation_challenges WHERE user_id='%s'" %
                           admin).strip() == '0', 'Неверный первый фактор создал challenge')
        client.expect('POST', '/api/v1/auth/login', 403, admin_pass)
        start_key = self.mutation_headers()
        challenge, event = self.start_during_delivery_outage(client, admin_pass, start_key)
        challenge_id = str(uuid.UUID(challenge['challengeId']))
        path = self.mfa + challenge_id
        e.require('accessToken' not in challenge and 'refreshToken' not in challenge
                  and challenge['maskedDestination'] != admin_pass['email'] and self.sessions(admin) == 0,
                  'Первый фактор выдал полномочия или показал адрес')
        repeat = client.expect('POST', self.start, 200, admin_pass, start_key).json()
        e.require(repeat['challengeId'] == challenge_id, 'Повтор входа создал другой challenge')
        new_start = client.expect('POST', self.start, 200, admin_pass, self.mutation_headers()).json()
        e.require(new_start['challengeId'] == challenge_id, 'Новый ключ сбросил действующий challenge')
        first_code = self.wait_mail(mailbox, admin_pass['email'], 1)
        actual_event = self.sql('auth_db', "SELECT event_id FROM taska.confirmation_challenges WHERE id='%s'" %
                                 challenge_id).strip()
        e.require(actual_event == event, 'Повтор доставки после отказа сменил идентификатор события')
        client.expect('POST', path + '/resend', 429, headers=self.mutation_headers())
        self.sql('auth_db', """
            UPDATE taska.confirmation_challenges SET last_sent_at=now()-interval '61 seconds' WHERE id='%s';
            """ % challenge_id)
        resend_key = self.mutation_headers()
        replacement = client.expect('POST', path + '/resend', 200, headers=resend_key).json()
        e.require(replacement['expiresAt'] == challenge['expiresAt'], 'Повторная отправка продлила срок')
        client.expect('POST', path + '/resend', 200, headers=resend_key)
        next_code = self.wait_mail(mailbox, admin_pass['email'], 2)
        e.require(first_code != next_code, 'Повторная отправка сохранила старый код')
        wrong_key = self.mutation_headers()
        for _ in range(2):
            client.expect('POST', path + '/verify', 401, {'code': first_code}, wrong_key)
        used = int(self.sql('auth_db', "SELECT attempts FROM taska.confirmation_challenges WHERE id='%s'" %
                            challenge_id).strip())
        e.require(used == 1 and self.sessions(admin) == 0, 'Повтор ошибки сжёг ещё одну попытку или выдал сессию')

        def verify(_):
            key = self.mutation_headers()
            outcome = e.Http(self.state['origin'], timeout=20).request('POST', path + '/verify',
                                                                       {'code': next_code}, key)
            return key, outcome
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(verify, range(2)))
        e.require(sorted(r.status for _, r in outcomes) == [200, 401] and self.sessions(admin) == 1,
                  'Одноразовый код подтвердил больше одной сессии')
        success_key, success = next((key, result) for key, result in outcomes if result.status == 200)
        issued = success.json()
        e.require(issued['mfaVerified'], 'Сессия не помечена подтверждённой MFA')
        e.Http(self.state['origin'], issued['accessToken']).expect('GET', '/api/v1/users/me', 200)
        client.expect('POST', path + '/verify', 401, {'code': next_code}, success_key)
        client.expect('POST', path + '/verify', 401, {'code': next_code}, self.mutation_headers())
        refreshed = client.expect('POST', self.start + '/refresh', 200,
                                  {'refreshToken': issued['refreshToken']}, self.mutation_headers()).json()
        e.require(refreshed['mfaVerified'] and refreshed['sessionId'] == issued['sessionId'],
                  'Refresh потерял признак MFA или сменил сессию')

        exhausted, exhausted_pass = self.user('owned-mfa-exhausted')
        e_challenge = client.expect('POST', self.start, 200, exhausted_pass, self.mutation_headers()).json()
        e_id = str(uuid.UUID(e_challenge['challengeId']))
        e_code = self.wait_mail(mailbox, exhausted_pass['email'], 1)
        wrong_code = str((int(e_code) + 1) % 100_000_000).zfill(8)
        for _ in range(5):
            client.expect('POST', self.mfa + e_id + '/verify', 401, {'code': wrong_code}, self.mutation_headers())
        client.expect('POST', self.mfa + e_id + '/verify', 401, {'code': e_code}, self.mutation_headers())
        client.expect('POST', self.start, 429, exhausted_pass, self.mutation_headers())
        e.require(self.sessions(exhausted) == 0, 'Исчерпание попыток обошло MFA')

        invalidated, invalidated_pass = self.user('owned-mfa-revoked')
        i_challenge = client.expect('POST', self.start, 200, invalidated_pass, self.mutation_headers()).json()
        i_id = str(uuid.UUID(i_challenge['challengeId']))
        i_code = self.wait_mail(mailbox, invalidated_pass['email'], 1)
        self.sql('auth_db', "UPDATE taska.users SET auth_version=auth_version+1 WHERE id='%s'" % invalidated)
        client.expect('POST', self.mfa + i_id + '/verify', 401, {'code': i_code}, self.mutation_headers())
        e.require(self.sessions(invalidated) == 0, 'После смены версии аккаунта сработал старый код')
        changed_email = 'owned-mfa-changed@harness.invalid'
        self.sql('auth_db', "UPDATE taska.users SET email='%s' WHERE id='%s'" % (changed_email, invalidated))
        client.expect('POST', self.start, 403, dict(invalidated_pass, email=changed_email), self.mutation_headers())
        e.require(self.sql('auth_db', "SELECT email_verified_at IS NULL FROM taska.users WHERE id='%s'" %
                           invalidated).strip() == 't', 'Смена адреса сохранила подтверждение старой почты')

        expired, expired_pass = self.user('owned-mfa-expired')
        x_challenge = client.expect('POST', self.start, 200, expired_pass, self.mutation_headers()).json()
        x_id = str(uuid.UUID(x_challenge['challengeId']))
        x_code = self.wait_mail(mailbox, expired_pass['email'], 1)
        self.sql('auth_db', """
            UPDATE taska.confirmation_challenges SET issued_at=now()-interval '11 minutes',
              expires_at=now()-interval '1 minute' WHERE id='%s'
            """ % x_id)
        client.expect('POST', self.mfa + x_id + '/verify', 401, {'code': x_code}, self.mutation_headers())
        e.require(self.sessions(expired) == 0, 'Просроченный код создал сессию')
        return {'normalSession': 'PASS', 'verifiedEmailOnlyAndLegacyDenied': 'PASS',
                'mailRetryWithStableIdentity': 'PASS',
                'privateEmailWhileRegularFlagOff': 'PASS', 'boundedResendAndFixedExpiry': 'PASS',
                'wrongCodeAndConcurrentSingleUse': 'PASS', 'refreshPreservesAssurance': 'PASS',
                'attemptLimit': 'PASS', 'authGenerationRevocation': 'PASS', 'expiredCode': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='admin-email-mfa', local_cls=AdminEmailMfaLocal)
