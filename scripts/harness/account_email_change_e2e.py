"""TAS-479: owned web REST, signed mTLS, PostgreSQL and nonce-protected SMTP.

Includes plan terms / recovery / notification regressions. Social session is an
owned authentication fixture, not a claim of external OAuth-provider coverage.
"""
import base64
import re
import secrets
import uuid
from concurrent.futures import ThreadPoolExecutor
import e2e as e
import trusted_rpc_e2e as t
from plan_terms_e2e import PlanTermsLocal
from account_profile_e2e import AccountProfileLocal


class AccountEmailChangeLocal(PlanTermsLocal):
    def __init__(self, *args):
        super().__init__(*args)
        self.account_security_key = base64.b64encode(secrets.token_bytes(32)).decode()

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props.update({'taska.b2b.account-security.keys': 'owned:' + self.account_security_key,
                          'taska.b2b.account-security.active-key': 'owned',
                          'taska.b2b.account-security.dispatch-enabled': 'false'})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.AccountEmailChangeService/'
        for method, action in (('Start', 'requestAccountEmailChange'), ('Confirm', 'confirmAccountEmailChange'),
                               ('Resend', 'resendAccountEmailChange')):
            self.edge('api-gateway', 'auth-service', base + method, action, ['WEB_GLOBAL'],
                      ['account:read', 'account:write'], mode='NONE')
            self.edge('api-gateway', 'auth-service', base + method, action, ['WEB_TENANT'], ['read', 'write'])
        self.edge('auth-service', 'auth-service', base + 'RunOutbox', 'runEmailChangeOutbox', ['SERVICE'],
                  ['account-security:dispatch'], 'ACCOUNT_SECURITY', 'NONE')
        self.refresh()

    def email_dispatch(self):
        self.probe('emailChangeOutbox', 'auth-service', targetService='auth-service', purpose='ACCOUNT_SECURITY')
        self.probe('runAccount', 'notification-service', purpose='NOTIFICATION_DELIVERY')

    def email_code(self, email):
        self.email_dispatch()
        messages = [m for m in self.mailbox() if email in m['to'] and m['htmlAlternative'] and 'Verify your new Taska email' in m['subject']]
        e.require(bool(messages), 'Owned email change code was not delivered')
        codes = re.findall(r'(?<!\d)\d{8}(?!\d)', messages[-1]['body'])
        e.require(len(codes) == 1, 'Expected one limited email change code')
        return codes[0]

    @staticmethod
    def mutation_key():
        return {'Idempotency-Key': str(uuid.uuid4())}

    def scenarios(self):
        report = super().scenarios()
        user = str(uuid.uuid4())
        old, new = 'old-' + user + '@harness.invalid', 'new-' + user + '@harness.invalid'
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status) VALUES('%s','%s','Email fixture','ACTIVE');" % (user, old))
        tenant = self.notification_fixture['tenant_b']
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, user))
        global_client = AccountProfileLocal.global_client(self, user)
        client, tenant_session = self.member_client(tenant, user, 1)
        self.sql('auth_db', "UPDATE taska.web_sessions SET assurance='SOCIAL' WHERE user_id='%s';" % user)
        before = self.sql('tenant_db', "SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m WHERE user_id='%s';" % user).strip()
        profile = client.expect('GET', '/api/v1/users/me', 200).json()
        e.Http(self.state['origin']).expect('POST', '/api/v1/auth/password-recovery', 202, {'email': old}, self.mutation_key())
        old_recovery = self.proof(old)
        path = '/api/v1/account/email-changes'
        required = global_client.expect('POST', path, 400, {}, self.mutation_key()).json()
        e.require(required['violations'][0]['field'] == 'newEmail' and required['violations'][0]['code'] == 'REQUIRED', 'Missing email lost its validation reason')
        start_key = self.mutation_key()
        challenge = global_client.expect('POST', path, 201, {'newEmail': new}, start_key).json()
        e.require(global_client.expect('POST', path, 201, {'newEmail': new}, start_key).json() == challenge, 'Start replay changed result')
        e.require(challenge['purpose'] == 'CHANGE_EMAIL' and challenge['resendsRemaining'] == 3 and 'code' not in challenge, 'Invalid public challenge')
        e.require(client.expect('GET', '/api/v1/users/me', 200).json()['email'] == old, 'Email changed before confirmation')
        code = self.email_code(new)
        wrong = '00000000' if code != '00000000' else '11111111'
        bad_key = self.mutation_key()
        for _ in range(2):
            bad = client.expect('POST', path + '/confirm', 400, {'challengeId': challenge['challengeId'], 'code': wrong}, bad_key).json()
            e.require(bad['code'] == 'VALIDATION_FAILED' and bad['violations'][0]['field'] == 'code' and bad['violations'][0]['code'] == 'MISMATCH', 'Wrong code did not give field validation')
        attempts = self.sql('auth_db', "SELECT attempts FROM taska.email_change_challenges WHERE id='%s';" % challenge['challengeId']).strip()
        e.require(attempts == '1', 'Same-key wrong-code replay burned another attempt')
        early = client.expect('POST', path + '/' + challenge['challengeId'] + '/resend', 429, headers=self.mutation_key())
        e.require(1 <= int(early.headers.get('Retry-After', '0')) <= 60, 'Cooldown lost its remaining wait')
        self.sql('auth_db', "UPDATE taska.email_change_challenges SET sent_at=sent_at-interval '61 seconds' WHERE id='%s';" % challenge['challengeId'])
        resent = client.expect('POST', path + '/' + challenge['challengeId'] + '/resend', 201, headers=self.mutation_key()).json()
        e.require(resent['expiresAt'] == challenge['expiresAt'] and resent['resendsRemaining'] == 2, 'Resend changed deadline or lost remaining budget')
        second = self.email_code(new)
        e.require(second != code, 'Resend did not rotate code')
        client.expect('POST', path + '/confirm', 400, {'challengeId': challenge['challengeId'], 'code': code}, self.mutation_key())
        confirm_key = self.mutation_key()
        def confirm():
            return client.expect('POST', path + '/confirm', 204, {'challengeId': challenge['challengeId'], 'code': second}, confirm_key)
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda _: confirm(), range(2)))
        for reader in (client, global_client):
            current = reader.expect('GET', '/api/v1/users/me', 200).json()
            e.require(current['id'] == profile['id'] and current['email'] == new, 'Identity/session did not survive email confirmation')
        e.require(self.sql('tenant_db', "SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m WHERE user_id='%s';" % user).strip() == before, 'Email change modified memberships')
        e.Http(self.state['origin']).expect('POST', '/api/v1/auth/password-recovery/complete', 422,
                {'token': old_recovery, 'newPassword': 'NeverApplied1!'}, self.mutation_key())
        client.expect('POST', path + '/confirm', 404, {'challengeId': challenge['challengeId'], 'code': second}, self.mutation_key())
        self.email_dispatch()
        notices = [m for m in self.mailbox() if old in m['to'] and m['htmlAlternative'] and 'Your Taska email changed' in m['subject']]
        e.require(len(notices) == 1, 'Old-address security notice missing or duplicated')
        e.require(all(value not in notices[0]['body'] for value in (code, second, new, 'https://')), 'Security notice exposed a code/link/new destination')
        self.email_dispatch()
        e.require(len([m for m in self.mailbox() if old in m['to'] and m['htmlAlternative'] and 'Your Taska email changed' in m['subject']]) == 1, 'Retry duplicated security notice')
        event = self.sql('auth_db', "SELECT payload::text FROM taska.outbox_events WHERE aggregate_id='%s' AND event_type='UserEmailChanged';" % user)
        e.require('contactVersion' in event and '@' not in event and code not in event and second not in event, 'Lifecycle outbox exposed private material')

        same = self.sql('auth_db', "SELECT count(*) FROM taska.email_change_outbox o JOIN taska.outbox_events e ON e.id=o.id WHERE o.user_id='%s' AND o.kind='EMAIL_CHANGED' AND (o.event_json::jsonb->>'occurredAt')::timestamptz=e.created_at;" % user).strip()
        e.require(same == '1', 'Native and Kafka lifecycle envelopes disagree on occurrence time')
        exhausted = client.expect('POST', path, 201, {'newEmail': 'exhaust-' + user + '@harness.invalid'}, self.mutation_key()).json()
        for remaining in (2, 1, 0):
            self.sql('auth_db', "UPDATE taska.email_change_challenges SET sent_at=sent_at-interval '61 seconds' WHERE id='%s';" % exhausted['challengeId'])
            current = client.expect('POST', path + '/' + exhausted['challengeId'] + '/resend', 201, headers=self.mutation_key()).json()
            e.require(current['resendsRemaining'] == remaining and current['expiresAt'] == exhausted['expiresAt'], 'Exhaustion changed challenge bounds')
        failure = client.expect('POST', path + '/' + exhausted['challengeId'] + '/resend', 429, headers=self.mutation_key())
        e.require(failure.json()['details']['reason'] == 'RESEND_LIMIT' and 'retry-after' not in {k.lower() for k in failure.headers}, 'Resend exhaustion still suggests waiting')
        self.sql('auth_db', "UPDATE taska.web_sessions SET created_at=created_at-interval '6 minutes' WHERE user_id='%s';" % user)
        reauth = global_client.expect('POST', path, 403, {'newEmail': 'late-' + user + '@harness.invalid'}, self.mutation_key()).json()
        e.require(reauth['code'] == 'REAUTHENTICATION_REQUIRED', 'Passwordless reauthentication lost its own denial')
        report['emailChangeResendBudgetAndPasswordlessReauthentication'] = 'PASS'
        report['emailChangeWebReauthResendAndPrivateCode'] = 'PASS'
        report['emailChangeSingleConsumeLostResponseAndStableIdentity'] = 'PASS'
        report['emailChangeOldAddressSecretlessNoticeAndStaleRecovery'] = 'PASS'
        return report


if __name__ == '__main__':
    t.main(description=__doc__, scenario='account-email-change', local_cls=AccountEmailChangeLocal)
