"""TAS-327: owned REST/mTLS/private SMTP recovery, session revocation and receipts.

Includes native notification delivery regressions; never switches the shared stage.
Proofs are read only from the nonce-protected owned fake mailbox, not from SQL.
"""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import re
import secrets
import time
import uuid
from urllib.parse import urlsplit, parse_qs
import e2e as e
import trusted_rpc_e2e as t
from notification_delivery_e2e import NotificationDeliveryLocal
from account_profile_e2e import AccountProfileLocal

class PasswordRecoveryLocal(NotificationDeliveryLocal):
    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)
        self.recovery_key = base64.b64encode(secrets.token_bytes(32)).decode()

    def start_applications(self):
        # Compose health checks run inside the DB container. Confirm its service name is
        # visible from the application network before Java can cache a negative DNS result.
        deadline = time.monotonic() + 30
        while True:
            try:
                self.compose('run', '--rm', '--no-deps', '--entrypoint', 'getent',
                             'auth-service', 'hosts', 'database', timeout=10)
                break
            except (e.Failure, e.Blocked):
                if time.monotonic() >= deadline:
                    raise e.Blocked('Owned application-network database DNS is unavailable')
                time.sleep(1)
        super().start_applications()

    def compose(self, *args, timeout=600, input_text=None):
        if self.compose_file.exists() and args and args[0] in ('create', 'up'):
            config = json.loads(self.compose_file.read_text())
            if 'fake-smtp' in config['services']:
                config['services']['fake-smtp']['environment'] = {'OWNED_MAILBOX_KEY': self.mailbox_key}
                self.compose_file.write_text(json.dumps(config))
        return super().compose(*args, timeout=timeout, input_text=input_text)

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props.update({'taska.b2b.recovery.keys': 'owned:' + self.recovery_key,
                          'taska.b2b.recovery.active-key': 'owned',
                          'taska.b2b.recovery.reset-url': 'https://taska.ozero.dev/reset-password',
                          'taska.b2b.recovery.dispatch-enabled': 'false'})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.PasswordRecoveryService/'
        for method, action, scope in (('RequestPasswordRecovery', 'requestPasswordRecovery', 'recovery:request'),
                                       ('CompletePasswordRecovery', 'completePasswordRecovery', 'recovery:complete')):
            self.edge('api-gateway', 'auth-service', base + method, action, ['SERVICE'], [scope], 'ACCOUNT_RECOVERY', 'NONE')
        self.edge('auth-service', 'auth-service', base + 'RunOutbox', 'runPasswordRecoveryOutbox',
                  ['SERVICE'], ['recovery:dispatch'], 'ACCOUNT_RECOVERY', 'NONE')
        self.edge('auth-service', 'notification-service', 'ru.taska.b2b.v1.NotificationDeliveryService/EnqueueAccountPrivate',
                  'enqueueAccountPrivateDelivery', ['SERVICE'], ['notifications:publish'], 'NOTIFICATION_INGEST', 'NONE')
        self.edge('notification-service', 'auth-service', 'ru.taska.b2b.v1.PrivateDeliverySourceService/Prepare',
                  'preparePrivateNotificationDelivery', ['SERVICE'], ['notifications:prepare'], 'NOTIFICATION_DELIVERY', 'NONE')
        session_scopes = ['tenants:select', 'tenants:create', 'account:read', 'account:write']
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], session_scopes, mode='NONE')
        for rpc, action in ((base + 'GetMyPasswordState', 'getMyPasswordState'),
                             ('ru.taska.profile.v1.ProfileService/GetUserProfile', 'getUserProfile')):
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_GLOBAL'], session_scopes, mode='NONE')
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_TENANT'], ['read', 'write'])
        self.refresh()

    def dispatch(self):
        self.probe('recoveryOutbox', 'auth-service', purpose='ACCOUNT_RECOVERY')
        self.probe('runAccount', 'notification-service', purpose='NOTIFICATION_DELIVERY')

    def mailbox(self):
        control = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        control.expect('GET', '/messages', 403)
        return control.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()

    def proof(self, email):
        self.dispatch()
        messages = [m for m in self.mailbox() if email in m['to']]
        e.require(bool(messages), 'Owned recovery email was not delivered')
        e.require(messages[-1]['htmlAlternative'], 'Missing HTML email')
        urls = re.findall(r'https://[^\s]+', messages[-1]['body'])
        e.require(len(urls) == 1, 'Expected exactly one owned recovery action link')
        parsed = urlsplit(urls[0])
        e.require(parsed.path == '/reset-password' and not parsed.fragment, 'Incorrect recovery link route')
        proof = parse_qs(parsed.query).get('token', [])
        e.require(len(proof) == 1 and proof[0].startswith('pr1.'), 'Missing limited recovery proof')
        return proof[0]

    def scenarios(self):
        report = super().scenarios()
        public = e.Http(self.state['origin'])
        user, other = str(uuid.uuid4()), str(uuid.uuid4())
        email = 'recovery-' + user + '@harness.invalid'
        for actor, address in ((user, email), (other, 'other-' + other + '@harness.invalid')):
            self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','%s','Owned recovery','ACTIVE','USER');" % (actor, address))
        a, b = self.notification_fixture['tenant_a'], self.notification_fixture['tenant_b']
        clients = []
        for tenant in (a, b):
            self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, user))
            client, _ = self.member_client(tenant, user, 1)
            clients.append(client)
        global_client = AccountProfileLocal.global_client(self, user)
        independent = AccountProfileLocal.global_client(self, other)
        for client in (*clients, global_client):
            state = client.expect('GET', '/api/v1/users/me', 200).json()
            e.require(state.get('passwordSet') is False, 'Provider-only own password state is missing')
        independent.expect('GET', '/api/v1/users/me', 200)
        before = self.sql('tenant_db', "SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m WHERE user_id='%s';" % user).strip()
        start = '/api/v1/auth/password-recovery'
        complete = start + '/complete'
        key = str(uuid.uuid4())
        known = public.expect('POST', start, 202, {'email': email}, {'Idempotency-Key': key}).json()
        e.require(public.expect('POST', start, 202, {'email': email}, {'Idempotency-Key': key}).json() == known, 'Start receipt changed')
        unknown = public.expect('POST', start, 202, {'email': 'absent-' + user + '@harness.invalid'}, {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(known == unknown and set(known) == {'accepted', 'retryAfterSeconds'}, 'Recovery start reveals identity')
        proof = self.proof(email)
        report['publicRecoveryConcealmentAndPrivateActionMail'] = 'PASS'
        public.expect('POST', complete, 422, {'token': 'legacy-invite-proof', 'newPassword': 'OwnedNewPass1!'}, {'Idempotency-Key': str(uuid.uuid4())})
        reset_key = str(uuid.uuid4())
        body = {'token': proof, 'newPassword': 'OwnedNewPass1!'}
        public.expect('POST', complete, 204, body, {'Idempotency-Key': reset_key})
        public.expect('POST', complete, 204, body, {'Idempotency-Key': reset_key})
        public.expect('POST', complete, 409, {'token': proof, 'newPassword': 'DifferentPass2!'}, {'Idempotency-Key': reset_key})
        public.expect('POST', complete, 422, body, {'Idempotency-Key': str(uuid.uuid4())})
        for client in (*clients, global_client):
            client.expect('GET', '/api/v1/users/me', 401)
        independent.expect('GET', '/api/v1/users/me', 200)
        after = self.sql('tenant_db', "SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m WHERE user_id='%s';" % user).strip()
        e.require(before == after, 'Recovery changed memberships or roles')
        e.require(self.sql('auth_db', "SELECT auth_version||'|'||profile_version FROM taska.users WHERE id='%s';" % user).strip() == '2|1', 'Replay repeated reset or changed profile version')
        credentials = {'email': email, 'password': body['newPassword']}
        denied = public.expect('POST', '/api/v1/auth/login', 403, credentials).json()
        e.require(denied['code'] == 'SESSION_REQUIRED' and 'accessToken' not in denied, 'Classic login accepted')
        sessions = '/api/v1/auth/web-sessions'
        login = public.expect('POST', sessions, 200, credentials, {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(login['userId'] == user, 'Recovery authenticated another account')
        e.require(bool(login.get('accessToken')) and bool(login.get('refreshToken')), 'New password did not authenticate')
        report['atomicResetAndLostResponseReplayAcrossCompanies'] = 'PASS'
        current = e.Http(self.state['origin'], login['accessToken'])
        e.require(current.expect('GET', '/api/v1/users/me', 200).json().get('passwordSet') is True, 'New own password state is missing')
        self.dispatch()
        notices = self.sql('notification_db', "SELECT count(*) FROM taska.account_message_deliveries d JOIN taska.account_notifications n ON n.id=d.notification_id WHERE d.user_id='%s' AND n.notification_type='USER_PASSWORD_CHANGED' AND d.status='DELIVERED';" % user).strip()
        e.require(notices == '1', 'Password security event was missing or duplicated')
        e.require(any(email in m['to'] and m['htmlAlternative'] and 'Your Taska password has been changed' in m['body'] for m in self.mailbox()), 'Security email did not identify password change')
        report['passwordChangedSecurityDeliveryExactlyOnce'] = 'PASS'
        # A second recovery uses the ordinary state after the first reset; concurrent keys consume once.
        public.expect('POST', start, 202, {'email': email}, {'Idempotency-Key': str(uuid.uuid4())})
        second = self.proof(email)
        def finish(index):
            return public.request('POST', complete, {'token': second, 'newPassword': 'ConcurrentPass%d!' % index}, {'Idempotency-Key': str(uuid.uuid4())}).status
        with ThreadPoolExecutor(max_workers=2) as pool:
            statuses = sorted(pool.map(finish, (1, 2)))
        e.require(statuses == [204, 422], 'Competing recovery operations were not single-use')
        e.require(self.sql('auth_db', "SELECT auth_version FROM taska.users WHERE id='%s';" % user).strip() == '3', 'Competing recovery repeated credential generation')
        current.expect('GET', '/api/v1/users/me', 401)
        public.expect('POST', sessions + '/refresh', 401, {'refreshToken': login['refreshToken']},
                      {'Idempotency-Key': str(uuid.uuid4())})
        report['webSessionAndRefreshRevokedByNextReset'] = 'PASS'
        report['concurrentRecoverySingleConsume'] = 'PASS'
        report['ownedMailboxRejectsUnauthenticatedRead'] = 'PASS'
        return report

if __name__ == '__main__':
    t.main(description=__doc__, scenario='password-recovery', local_cls=PasswordRecoveryLocal)
