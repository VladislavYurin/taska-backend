"""TAS-481: signed operator adapter, private SMTP proof, MFA and revocation on owned fixtures."""
import base64
import json
import re
import secrets
import uuid
import zipfile
from pathlib import Path
import e2e as e
import trusted_rpc_e2e as t
from admin_email_mfa_e2e import AdminEmailMfaLocal

class AdminEmailEnrollmentLocal(AdminEmailMfaLocal):
    identities = AdminEmailMfaLocal.identities + ('taska-operator',)

    def __init__(self, *args):
        super().__init__(*args)
        self.account_key = base64.b64encode(secrets.token_bytes(32)).decode()

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props.update({'taska.b2b.account-security.keys': 'owned:' + self.account_key,
                          'taska.b2b.account-security.active-key': 'owned',
                          'taska.b2b.account-security.dispatch-enabled': 'true'})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for method, action in (('Start', 'startAdminEmailEnrollment'), ('Confirm', 'confirmAdminEmailEnrollment')):
            self.edge('taska-operator', 'auth-service', 'ru.taska.b2b.v1.AdminEmailEnrollmentService/' + method,
                      action, ['SERVICE'], ['admin-email:recover'], 'ADMIN_EMAIL_RECOVERY', 'NONE')
            self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AdminEmailEnrollmentService/' + method,
                      action, ['WEB_GLOBAL'], ['account:write'], 'USER', 'NONE')
        self.refresh()

    def operator(self, mode, user, key=None, **extra):
        libs = self.material / 'operator-libs'
        if not libs.exists():
            libs.mkdir(mode=0o700)
            with zipfile.ZipFile(self.dir / 'jars/auth-service.jar') as archive:
                for item in archive.infolist():
                    if item.filename.startswith('BOOT-INF/lib/') and item.filename.endswith('.jar'):
                        (libs / Path(item.filename).name).write_bytes(archive.read(item))
        params = self.material / ('operator-' + str(uuid.uuid4()) + '.json')
        e.private_json(params, {'material': str(self.material), 'environment': 'test', 'issuer': 'taska-operator',
                               'mode': mode, 'user': user, 'key': key or str(uuid.uuid4()),
                               'authPort': int(self.compose('port', 'auth-service', '9090').strip().rsplit(':', 1)[1]),
                               **extra})
        output = e.run_command(['java', '--class-path', str(libs / '*'),
                               str(self.root / 'scripts/operations/AdminEmailOperator.java'), str(params)],
                              self.root, 120, diagnostic_path=self.dir / 'operator-diagnostic.json')
        return json.loads(next(line for line in reversed(output.splitlines()) if line.startswith('{')))

    def enrollment_code(self, mailbox, recipient):
        import time
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            response = mailbox.request('GET', '/messages', headers={'X-Owned-Mailbox-Key': self.mailbox_key})
            if response.status == 200:
                codes = [match.group(1) for message in response.json()
                         if message['to'] == recipient and message['htmlAlternative'] and self.product in message['body']
                         and message['subject'] == f'Verify your {self.product} Admin email'
                         for match in re.finditer(r'^Code: ([0-9]{8})\s*$', message['body'], re.M)]
                if codes:
                    return codes[-1]
            time.sleep(0.5)
        raise e.Failure('Owned admin enrollment proof was not delivered')

    def scenarios(self):
        client = e.Http(self.state['origin'])
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        actor, password = self.user('owned-enrollment', verified=False)
        client.expect('POST', self.start, 403, password, self.mutation_headers())
        key = str(uuid.uuid4())
        c = self.operator('start', actor, key=key, email=password['email'], reason='CASE-481 verified operator')
        e.require(c == self.operator('start', actor, key=key, email=password['email'], reason='CASE-481 verified operator'),
                  'Operator replay changed the challenge')
        code = self.enrollment_code(mailbox, password['email'])
        confirm_key = str(uuid.uuid4())
        self.operator('confirm', actor, key=confirm_key, challenge=c['challengeId'], code=code)
        self.operator('confirm', actor, key=confirm_key, challenge=c['challengeId'], code=code)
        e.require(self.sessions(actor) == 0, 'Enrollment issued a session')
        login = client.expect('POST', self.start, 200, password, self.mutation_headers()).json()
        e.require('challengeId' in login and 'accessToken' not in login, 'Enrollment bypassed login MFA')
        login_code = self.wait_mail(mailbox, password['email'], 1)
        issued = client.expect('POST', self.mfa + login['challengeId'] + '/verify', 200,
                               {'code': login_code}, self.mutation_headers()).json()
        authed = e.Http(self.state['origin'], issued['accessToken'])
        authed.expect('GET', '/api/v1/users/me', 200)
        new_email = 'recovered-enrollment@harness.invalid'
        other, other_password = self.user('owned-recovery-admin')
        other_login = client.expect('POST', self.start, 200, other_password, self.mutation_headers()).json()
        other_code = self.wait_mail(mailbox, other_password['email'], 1)
        other_session = client.expect('POST', self.mfa + other_login['challengeId'] + '/verify', 200,
                                      {'code': other_code}, self.mutation_headers()).json()
        e.require(other != actor and other_session['mfaVerified'], 'Recovery actor is not another completed-MFA account')
        e.require(self.sql('auth_db', "SELECT u.global_role='GLOBAL_ADMIN' AND w.assurance='ADMIN_EMAIL_MFA' "
                           "AND w.state='ACTIVE' AND w.revoked_at IS NULL FROM taska.users u JOIN taska.web_sessions w "
                           "ON w.user_id=u.id WHERE u.id='%s' AND w.id='%s'" %
                           (other, str(uuid.UUID(other_session['sessionId'])))).strip() == 't',
                  'Recovery actor is not a current MFA administrator')
        web = {'issuer': 'api-gateway', 'token': other_session['accessToken']}
        recovery = self.operator('start', actor, email=new_email, reason='CASE-482 lost email verified admin', **web)
        recovery_code = self.enrollment_code(mailbox, new_email)
        self.operator('confirm', actor, challenge=recovery['challengeId'], code=recovery_code, **web)
        authed.expect('GET', '/api/v1/users/me', 401)
        e.require(self.sql('auth_db', "SELECT email='%s' AND email_verified_at IS NOT NULL FROM taska.users WHERE id='%s'" %
                           (new_email, actor)).strip() == 't', 'Recovery did not set the confirmed address')
        after = client.expect('POST', self.start, 200, dict(password, email=new_email), self.mutation_headers()).json()
        after_code = self.wait_mail(mailbox, new_email, 1)
        after_session = client.expect('POST', self.mfa + after['challengeId'] + '/verify', 200,
                                     {'code': after_code}, self.mutation_headers()).json()
        e.Http(self.state['origin'], after_session['accessToken']).expect('GET', '/api/v1/users/me', 200)
        e.require(self.sql('auth_db', "SELECT used_at IS NOT NULL FROM taska.email_change_challenges WHERE id='%s'" %
                           c['challengeId']).strip() == 't', 'Original enrollment code was not consumed')

        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.admin_email_audit WHERE result='SUCCEEDED'").strip() == '2',
                  'Expected one audit result per confirmed enrollment')
        return {'operatorMtlsSignedAdapter': 'PASS', 'smtpDestinationProof': 'PASS', 'idempotentConfirmation': 'PASS',
                'normalMfaAfterEnrollment': 'PASS', 'recoveryRevokesOldAccess': 'PASS', 'otherAdminPrimaryWebAuthority': 'PASS'}

if __name__ == '__main__':
    t.main(description=__doc__, scenario='admin-email-enrollment', local_cls=AdminEmailEnrollmentLocal)
