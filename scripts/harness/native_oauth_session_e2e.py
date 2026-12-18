"""TAS-604. REST, обновление OAuth-сессии и выбор компании в локальном контуре."""

import hashlib
import secrets
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_management_e2e import TenantManagementLocal, management_store


class NativeOAuthSessionLocal(TenantManagementLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['JAVA_TOOL_OPTIONS'] = '-XX:ActiveProcessorCount=2'
        if name == 'auth-service':
            props.update({'taska.signup.enabled': 'true', 'taska.oauth.github.enabled': 'true',
                          'taska.oauth.github.client-id': 'owned-github',
                          'taska.oauth.github.client-secret': secrets.token_urlsafe(32)})

    def exchange_code(self, subject, email):
        # Фикстура сохраняет результат уже проверенного callback в своей БД.
        code = secrets.token_urlsafe(32)
        digest = hashlib.sha256(code.encode()).hexdigest()
        self.sql('auth_db', """
            INSERT INTO taska.oauth_grants(code_hash,kind,provider,subject,email,return_to,target,expires_at)
            VALUES('%s','EXCHANGE','github','%s','%s','/projects','ui',now()+interval '1 minute');
            """ % (digest, subject, email))
        return code

    def verify_session(self, public, session, user, tenant):
        e.require(session['userId'] == user and session['tokenType'] == 'Bearer'
                  and session['mfaVerified'] is False and 'tenantId' not in session,
                  'Ответ OAuth не соответствует глобальной веб-сессии')
        assurance = self.sql('auth_db', """
            SELECT assurance FROM taska.web_sessions WHERE id='%s' AND user_id='%s';
            """ % (session['sessionId'], user)).strip()
        e.require(assurance == 'SOCIAL', 'OAuth не сохранил признак SOCIAL')
        refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                                  {'refreshToken': session['refreshToken']}, self.headers()).json()
        e.require(set(refreshed) == set(session) and refreshed['sessionId'] == session['sessionId']
                  and refreshed['refreshToken'] != session['refreshToken'],
                  'OAuth и refresh вернули разные реквизиты сессии либо прежний refresh')
        client = e.Http(public.origin, refreshed['accessToken'])
        client.expect('POST', '/api/v1/auth/tenant-sessions', 404,
                      {'tenantId': str(uuid.uuid4())}, self.headers())
        selected = client.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                 {'tenantId': tenant}, self.headers()).json()
        e.require(selected['tenantId'] == tenant and selected['userId'] == user,
                  'Выбор компании поменял владельца сессии')

    def scenarios(self):
        actor, ((tenant, _), _) = self.seed()
        public = e.Http(self.state['origin'])
        exchange = '/api/v1/auth/oauth/exchange'
        signup = '/api/v1/auth/oauth/signup'
        code = self.exchange_code('47101', 'owned@harness.invalid')
        signed = public.expect('POST', exchange, 200, {'code': code}).json()
        e.require(signed['status'] == 'SIGNED_IN', 'Вход через OAuth не завершился')
        self.verify_session(public, signed['session'], actor, tenant)
        public.expect('POST', exchange, 401, {'code': code})

        pending = public.expect('POST', exchange, 200, {
            'code': self.exchange_code('47102', 'social-new@harness.invalid')
        }).json()
        e.require(pending['status'] == 'SIGNUP_REQUIRED' and not pending.get('session'),
                  'Неизвестный аккаунт получил сессию до регистрации')
        request = {'signupToken': pending['signup']['signupToken'], 'displayName': 'Owned Social'}
        registered = public.expect('POST', signup, 200, request).json()
        user = str(uuid.UUID(registered['userId']))
        self.sql('tenant_db', """
            INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
            VALUES('%s','%s','MEMBER','ACTIVE');
            """ % (tenant, user))
        self.verify_session(public, registered, user, tenant)
        public.expect('POST', signup, 401, request)

        admin = str(uuid.uuid4())
        self.sql('auth_db', """
            INSERT INTO taska.users(id,email,display_name,status,global_role,email_verified_at)
            VALUES('%s','social-admin@harness.invalid','Owned Admin','ACTIVE','GLOBAL_ADMIN',now());
            """ % admin)
        challenge = public.expect('POST', exchange, 200, {
            'code': self.exchange_code('47103', 'social-admin@harness.invalid')
        }).json()
        e.require(challenge['status'] == 'MFA_REQUIRED' and challenge.get('mfaChallenge')
                  and not challenge.get('session'), 'Администратор получил сессию до MFA')
        e.require(self.sql('auth_db', """
            SELECT count(*) FROM taska.web_sessions WHERE user_id='%s';
            """ % admin).strip() == '0', 'До MFA сохранилась сессия администратора')
        return {'nativeExchangeAndSignup': 'PASS', 'refreshAndTenantSelection': 'PASS',
                'oneTimeCodesAndAdminMfa': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='native-oauth-session',
           local_cls=NativeOAuthSessionLocal, store_factory=management_store)
