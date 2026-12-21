"""TAS-328: публичный вход, native RPC, PostgreSQL и изолированная доставка SMTP."""
from concurrent.futures import ThreadPoolExecutor
import json
import re
import secrets
import time
import uuid
from urllib.parse import parse_qs, urlencode, urlsplit

import e2e as e
import trusted_rpc_e2e as t
from notification_delivery_e2e import NotificationDeliveryLocal


class AdminEmailMfaLocal(NotificationDeliveryLocal):
    product = 'Acme'
    start = '/api/v1/auth/web-sessions'
    mfa = '/api/v1/auth/mfa/challenges/'

    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)
        self.provider_code = secrets.token_urlsafe(32)

    def smtp_environment(self):
        return {'OWNED_MAILBOX_KEY': self.mailbox_key, 'OWNED_MFA_PROVIDER_CODE': self.provider_code}

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'notification-service':
            env['NOTIFICATION_BRAND_PRODUCT_NAME'] = self.product
            props['notification.native-delivery.scheduler-enabled'] = 'true'
        if name == 'auth-service':
            provider = 'http://fake-smtp:8090'
            props.update({'taska.oauth.github.enabled': 'true', 'taska.oauth.github.client-id': 'owned-mfa',
                          'taska.oauth.github.client-secret': self.provider_code,
                          'taska.oauth.github.authorization-uri': provider + '/authorize',
                          'taska.oauth.github.token-uri': provider + '/token',
                          'taska.oauth.github.user-uri': provider + '/user',
                          'taska.oauth.github.emails-uri': provider + '/emails'})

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
        self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AuthSessionService/RevokeWebSession',
                  'revokeWebSession', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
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
            response = mailbox.request('GET', '/messages', headers={'X-Owned-Mailbox-Key': self.mailbox_key})
            if response.status == 200:
                codes = [match.group(1) for message in response.json()
                         if message['to'] == recipient and message['htmlAlternative'] and self.product in message['body']
                         and message['subject'] == f'Your {self.product} Admin sign-in code'
                         for match in re.finditer(r'^Code: ([0-9]{8})\s*$', message['body'], re.M)]
                if len(codes) >= count:
                    return codes[count - 1]
            time.sleep(0.5)
        raise e.Failure('Изолированное почтовое сообщение с кодом не доставлено')

    @staticmethod
    def mutation_headers():
        return {'Idempotency-Key': str(uuid.uuid4())}

    def sessions(self, actor):
        return int(self.sql('auth_db', "SELECT count(*) FROM taska.web_sessions WHERE user_id='%s'" % actor).strip())

    def require_delivery_route(self, edge, allowed):
        for service in ('auth-service', 'notification-service'):
            trust = json.loads(self.compose('exec', '-T', service, 'cat', '/run/trust/trust.json'))
            e.require((edge in trust['edges']) == allowed,
                      f'Правило доставки MFA в {service} не соответствует сценарию')

    def private_delivery_count(self, event):
        return int(self.sql('notification_db', """
            SELECT count(*) FROM taska.account_private_deliveries
            WHERE producer_service='auth-service' AND source_event_id='%s' AND purpose='ADMIN_LOGIN'
            """ % event).strip())

    def start_during_delivery_outage(self, client, credentials, headers):
        with self.lock:
            edge = next(x for x in self.snapshot['edges']
                        if x['issuer'] == 'auth-service'
                        and x['rpc'].endswith('/EnqueueAccountPrivate'))
            self.snapshot['edges'].remove(edge)
        try:
            self.refresh()
            self.require_delivery_route(edge, allowed=False)
            challenge = client.expect('POST', self.start, 200, credentials, headers).json()
            challenge_id = str(uuid.UUID(challenge['challengeId']))
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                event = self.sql('auth_db', """
                    SELECT event_id FROM taska.confirmation_challenges
                    WHERE id='%s' AND enqueue_after>clock_timestamp()
                    """ % challenge_id).strip()
                if event:
                    event = str(uuid.UUID(event))
                    e.require(self.private_delivery_count(event) == 0,
                              'Notification-service принял событие до восстановления разрешения')
                    return challenge, event
                time.sleep(0.5)
            raise e.Failure('Отказ доверенного канала не оставил доставку на повтор')
        finally:
            with self.lock:
                self.snapshot['edges'].append(edge)
            self.refresh()
            self.require_delivery_route(edge, allowed=True)

    def social_sign_in(self, client, mailbox):
        actor = str(uuid.uuid4())
        email = 'owned-mfa-social@harness.invalid'
        self.sql('auth_db', f"""
            INSERT INTO taska.users(id,email,display_name,status,global_role,email_verified_at)
            VALUES('{actor}','{email}','Администратор провайдера','ACTIVE','GLOBAL_ADMIN',now());
            INSERT INTO taska.credentials(user_id,credential_type,provider,subject)
            VALUES('{actor}','OAUTH','github','36201');
            """)
        source = self.root / 'scripts/harness/admin_mfa_oauth_fixture.py'
        self.compose('cp', str(source), 'fake-smtp:/tmp/admin-mfa-provider.py')
        self.compose('exec', '-T', '-d', 'fake-smtp', 'python', '/tmp/admin-mfa-provider.py')

        route = '/api/v1/auth/oauth/github'
        started = client.expect('GET', route + '/start', 302)
        state = parse_qs(urlsplit(started.header('Location')).query)['state'][0]
        cookie = started.header('Set-Cookie').split(';', 1)[0]
        callback = client.expect('GET', route + '/callback?' + urlencode(
            {'state': state, 'code': self.provider_code}), 302, headers={'Cookie': cookie})
        result = parse_qs(urlsplit(callback.header('Location')).query)
        e.require('code' in result, 'Провайдер не завершил первый фактор')
        exchanged = client.expect('POST', '/api/v1/auth/oauth/exchange', 200, {'code': result['code'][0]}).json()
        e.require(exchanged['status'] == 'MFA_REQUIRED' and exchanged.get('session') is None
                  and exchanged.get('signup') is None and self.sessions(actor) == 0,
                  'Первый фактор провайдера выдал полномочия до подтверждения')
        challenge = exchanged['mfaChallenge']
        challenge_id = str(uuid.UUID(challenge['challengeId']))
        e.require(challenge['purpose'] == 'ADMIN_LOGIN' and challenge['maskedDestination'] != email
                  and challenge['resendsRemaining'] == 3,
                  'Social-вход вернул неверное назначение или показал адрес')
        code = self.wait_mail(mailbox, email, 1)
        route = self.mfa + challenge_id + '/verify'
        session = client.expect('POST', route, 200, {'code': code}, self.mutation_headers()).json()
        e.require(session['mfaVerified'] and session['userId'] == actor and self.sessions(actor) == 1,
                  'Второй фактор не выдал одну подтверждённую сессию нужному администратору')
        client.expect('POST', route, 401, {'code': code}, self.mutation_headers())

    def scenarios(self):
        client = e.Http(self.state['origin'], timeout=20)
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        ordinary, ordinary_pass = self.user('owned-mfa-member', admin=False)
        unverified, unverified_pass = self.user('owned-mfa-unverified', verified=False)
        admin, admin_pass = self.user('owned-mfa-admin')
        locked, locked_pass = self.user('owned-mfa-locked')
        self.sql('auth_db', "UPDATE taska.users SET status='LOCKED',locked_until=now()+interval '10 minutes' "
                 "WHERE id='%s'" % locked)
        denied = client.expect('POST', self.start, 403, locked_pass, self.mutation_headers()).json()
        e.require(denied['code'] == 'ACCOUNT_LOCKED' and denied['details']['code'] == 'ACCOUNT_LOCKED'
                  and denied['details']['lockedUntil'] and self.sessions(locked) == 0,
                  'Отказ блокировки не передал код или срок либо создал сессию')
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
        e.require(challenge['resendsRemaining'] == 3
                  and 'accessToken' not in challenge and 'refreshToken' not in challenge
                  and challenge['maskedDestination'] != admin_pass['email'] and self.sessions(admin) == 0,
                  'Первый фактор выдал полномочия или показал адрес')
        repeat = client.expect('POST', self.start, 200, admin_pass, start_key).json()
        e.require(repeat['challengeId'] == challenge_id, 'Повтор входа создал другой challenge')
        new_start = client.expect('POST', self.start, 200, admin_pass, self.mutation_headers()).json()
        e.require(new_start['challengeId'] == challenge_id, 'Новый ключ сбросил действующий challenge')
        first_code = self.wait_mail(mailbox, admin_pass['email'], 1)
        actual_event = self.sql('auth_db', "SELECT event_id FROM taska.confirmation_challenges WHERE id='%s'" %
                                 challenge_id).strip()
        e.require(actual_event == event and self.private_delivery_count(event) == 1,
                  'После восстановления разрешения ожидалась одна доставка с исходным идентификатором')
        early = client.expect('POST', path + '/resend', 429, headers=self.mutation_headers())
        e.require(early.json()['code'] == 'MFA_RETRY_LATER'
                  and early.json()['details']['retryAfterSeconds'] == early.header('Retry-After')
                  and 0 < int(early.header('Retry-After')) <= 60, 'Неточное ожидание повторной отправки')
        self.sql('auth_db', """
            UPDATE taska.confirmation_challenges SET last_sent_at=now()-interval '61 seconds' WHERE id='%s';
            """ % challenge_id)
        resend_key = self.mutation_headers()
        replacement = client.expect('POST', path + '/resend', 200, headers=resend_key).json()
        e.require(replacement['expiresAt'] == challenge['expiresAt'], 'Повторная отправка продлила срок')
        repeated = client.expect('POST', path + '/resend', 200, headers=resend_key).json()
        e.require(repeated['resendsRemaining'] == replacement['resendsRemaining'] == 2,
                  'Повтор с тем же ключом изменил остаток отправок')
        next_code = self.wait_mail(mailbox, admin_pass['email'], 2)
        e.require(first_code != next_code, 'Повторная отправка сохранила старый код')
        wrong_key = self.mutation_headers()
        for _ in range(2):
            error = client.expect('POST', path + '/verify', 401, {'code': first_code}, wrong_key).json()
            e.require(error['code'] == 'INVALID_MFA_CHALLENGE' and error['details']['reason'] == 'CODE_MISMATCH'
                      and error['details']['attemptsRemaining'] == '4', 'Неверный остаток попыток')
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
        replay = client.expect('POST', path + '/verify', 409, {'code': next_code}, success_key).json()
        e.require(replay['code'] == 'MFA_ALREADY_VERIFIED' and replay['details'] == {'code': replay['code']}
                  and 'accessToken' not in replay and 'refreshToken' not in replay and self.sessions(admin) == 1,
                  'Повтор успешного подтверждения не сохранил результат')
        consumed = client.expect('POST', path + '/verify', 401, {'code': next_code}, self.mutation_headers()).json()
        e.require(consumed['details']['reason'] == 'CONSUMED', 'Не распознано погашение кода')
        refreshed = client.expect('POST', self.start + '/refresh', 200,
                                  {'refreshToken': issued['refreshToken']}, self.mutation_headers()).json()
        e.require(refreshed['mfaVerified'] and refreshed['sessionId'] == issued['sessionId'],
                  'Refresh потерял признак MFA или сменил сессию')

        session = e.Http(self.state['origin'], refreshed['accessToken'])
        logout = self.start + '/current'
        missing = session.expect('DELETE', logout, 400)
        e.require(missing.header('Content-Type').startswith('application/problem+json'),
                  'Не указан тип ошибки выхода')
        session.expect('GET', '/api/v1/users/me', 200)
        session.expect('DELETE', logout, 204, headers=self.mutation_headers())
        session.expect('GET', '/api/v1/users/me', 401)
        client.expect('POST', self.start + '/refresh', 401, {'refreshToken': refreshed['refreshToken']},
                      self.mutation_headers())
        exhausted, exhausted_pass = self.user('owned-mfa-exhausted')
        e_challenge = client.expect('POST', self.start, 200, exhausted_pass, self.mutation_headers()).json()
        e_id = str(uuid.UUID(e_challenge['challengeId']))
        e_code = self.wait_mail(mailbox, exhausted_pass['email'], 1)
        wrong_code = str((int(e_code) + 1) % 100_000_000).zfill(8)
        for _ in range(5):
            client.expect('POST', self.mfa + e_id + '/verify', 401, {'code': wrong_code}, self.mutation_headers())
        final = client.expect('POST', self.mfa + e_id + '/verify', 401, {'code': e_code}, self.mutation_headers())
        e.require(final.json()['details']['reason'] == 'ATTEMPTS_EXHAUSTED'
                  and 'attemptsRemaining' not in final.json()['details'], 'Не распознан предел попыток')
        wait = client.expect('POST', self.start, 429, exhausted_pass, self.mutation_headers())
        e.require(wait.json()['details']['retryAfterSeconds'] == wait.header('Retry-After')
                  and 60 < int(wait.header('Retry-After')) <= 600, 'Неверный срок блокировки нового входа')
        exhausted_row = self.sql('auth_db', """
            SELECT attempts=5 AND max_attempts=5 AND consumed_at IS NULL AND expires_at>clock_timestamp()
            FROM taska.confirmation_challenges WHERE id='%s'
            """ % e_id).strip()
        e.require(exhausted_row == 't' and self.sessions(exhausted) == 0,
                  'Лимит попыток не сохранился у действующего запроса или была выпущена сессия')

        invalidated, invalidated_pass = self.user('owned-mfa-revoked')
        i_challenge = client.expect('POST', self.start, 200, invalidated_pass, self.mutation_headers()).json()
        i_id = str(uuid.UUID(i_challenge['challengeId']))
        i_code = self.wait_mail(mailbox, invalidated_pass['email'], 1)
        self.sql('auth_db', "UPDATE taska.users SET auth_version=auth_version+1 WHERE id='%s'" % invalidated)
        denial = client.expect('POST', self.mfa + i_id + '/verify', 401, {'code': i_code}, self.mutation_headers()).json()
        e.require(denial['details']['reason'] == 'STALE', 'Ожидался отказ STALE')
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
        denial = client.expect('POST', self.mfa + x_id + '/verify', 401, {'code': x_code}, self.mutation_headers()).json()
        e.require(denial['details']['reason'] == 'EXPIRED', 'Ожидался отказ EXPIRED')
        e.require(self.sessions(expired) == 0, 'Просроченный код создал сессию')
        self.social_sign_in(client, mailbox)
        return {'normalSession': 'PASS', 'verifiedEmailOnlyAndLegacyDenied': 'PASS',
                'providerOnlyAdminMfa': 'PASS', 'lockedAccount': 'PASS', 'webLogout': 'PASS',
                'successfulReplayConflict': 'PASS', 'mfaRemainingAndRetry': 'PASS',
                'mailRetryWithStableIdentity': 'PASS',
                'privateEmailWhileRegularFlagOff': 'PASS', 'boundedResendAndFixedExpiry': 'PASS',
                'wrongCodeAndConcurrentSingleUse': 'PASS', 'refreshPreservesAssurance': 'PASS',
                'attemptLimit': 'PASS', 'authGenerationRevocation': 'PASS', 'expiredCode': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='admin-email-mfa', local_cls=AdminEmailMfaLocal)
