"""TAS-561/TAS-601. Six local apps, isolated databases, fresh trust, synthetic purpose and SoftHSM only."""
import base64
import re
import os
import secrets
import uuid
import shutil
import time

import e2e as e
import trusted_rpc_e2e as t
from notification_delivery_e2e import NotificationDeliveryLocal
from tenant_management_e2e import TenantManagementLocal, management_store


class NativeRolloutLocal(NotificationDeliveryLocal):
    user = TenantManagementLocal.user
    web_client = TenantManagementLocal.web_client
    global_client = TenantManagementLocal.global_client
    headers = staticmethod(TenantManagementLocal.headers)

    modules = ('auth-service', 'tenant-service', 'billing-service', 'workflow-service', 'notification-service', 'api-gateway')

    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)

    def smtp_environment(self):
        return {'OWNED_MAILBOX_KEY': self.mailbox_key}

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['JAVA_TOOL_OPTIONS'] = '-Xms64m -Xmx256m -XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1'
        if name == 'api-gateway':
            props['taska.rpc.trust.billing-port'] = '9090'
        if name == 'billing-service':
            env['BILLING_CATALOG_CURSOR_KEY'] = base64.b64encode(secrets.token_bytes(32)).decode()
        if name == 'auth-service':
            props.update({'taska.signup.enabled': 'true',
                          'taska.b2b.account-security.keys': 'owned:' + base64.b64encode(secrets.token_bytes(32)).decode(),
                          'taska.b2b.account-security.active-key': 'owned'})
        if name == 'notification-service':
            props.update({'notification.native-delivery.scheduler-enabled': 'true',
                          'notification.native-delivery.invitation-join-url': 'https://app.harness.invalid/join'})
        if name != 'tenant-service':
            return
        self.token = self.material / 'owned-token'
        self.token.mkdir(mode=0o700)
        for file in ('libsofthsm2.so', 'softhsm2-util'):
            path = self.root / 'target/owned-pkcs11' / file
            if not path.is_file():
                raise e.Blocked('Prepare the local SoftHSM fixture before running TAS-561')
            shutil.copyfile(path, self.token / file)
            (self.token / file).chmod(0o700)
        self.command('docker', 'run', '--rm', '--network=none', '--cpus=1', '--memory=192m',
                     '--user', f'{os.getuid()}:{os.getgid()}', '--entrypoint', 'sh',
                     '-v', str(self.token) + ':/owned', '-i', 'eclipse-temurin:21-jre',
                     input_text=(self.root / 'scripts/harness/init_owned_softhsm.sh').read_text())
        self.assessment = self.token / 'assessment'
        self.write_purpose()
        env['SOFTHSM2_CONF'] = '/owned/token.conf'
        env['JAVA_TOOL_OPTIONS'] += ' -Djava.security.properties=/owned/java.security'
        props.update({'taska.free.enabled': 'true', 'taska.free.pin-file': '/owned/pin',
                      'taska.free.active-version': '1', 'taska.free.matching-versions': '1',
                      'taska.free.assessment-file': '/owned/assessment'})

    def write_purpose(self):
        # Generated only for this run, inside the harness's owned directory.
        self.assessment.write_text('purpose=FREE_ELIGIBILITY\nversion=OWNED_TEST\napprovedAt='
                                   + t.instant(-600) + '\nvalidUntil=' + t.instant(7200) + '\n')

    def configure_container(self, name, service):
        if name == 'tenant-service':
            service['volumes'].append(str(self.token) + ':/owned')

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
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        for method, action, scope in [('CreateTenant', 'createTenant', 'tenants:create'),
                                      ('GetTenantOperation', 'getTenantOperation', 'tenants:select'),
                                      ('ListTenants', 'listTenants', 'tenants:select')]:
            self.edge('api-gateway', 'tenant-service', 'ru.taska.b2b.v1.TenantService/' + method,
                      action, ['WEB_GLOBAL'], [scope], mode='NONE')
        self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/ListBillingPlans',
                  'listBillingPlans', ['SERVICE'], ['read'], 'billing', 'NONE')
        self.edge('tenant-service', 'billing-service', 'ru.taska.b2b.v1.BillingService/ResolvePublishedPlan',
                  'resolvePublishedPlan', ['SERVICE'], ['read', 'catalog:resolve'], 'billing', 'NONE')
        for audience, service, method, action in [
                ('tenant-service', 'TenantProvisioningService', 'ResumeTenantProvisioning', 'provisionTenant'),
                ('workflow-service', 'WorkflowProvisioningService', 'ProvisionTenantWorkflow', 'provisionTenantWorkflow'),
                ('billing-service', 'BillingProvisioningService', 'InitializeSubscription', 'initializeSubscription')]:
            self.edge('tenant-service', audience, 'ru.taska.b2b.v1.' + service + '/' + method, action,
                      ['SERVICE'], ['write', 'provisioning:write'], 'provisioning')
        self.edge('tenant-service', 'auth-service', 'ru.taska.b2b.v1.FreeIdentityService/ReadFreeIdentity',
                  'readFreeIdentity', ['SERVICE'], ['free:identity'], 'FREE_ELIGIBILITY', 'NONE')
        self.refresh()

    def start_applications(self):
        for name in self.modules:
            self.refresh()
            self.compose('cp', str(self.public / 'trust.json'), name + ':/run/trust/trust.json')
            self.compose('up', '-d', '--no-deps', name, timeout=180)
            self.wait_ready('http://' + self.compose('port', name, '8080').strip())

    def counts(self):
        return self.sql('tenant_db', 'SELECT (SELECT count(*) FROM taska.tenants),'
                        '(SELECT count(*) FROM taska.free_eligibility_ledger);').strip()

    def signup(self, public, tag):
        email, password = tag + '@harness.invalid', 'Fu1!' + secrets.token_hex(18)
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        public.expect('POST', '/api/v1/auth/signup', 202, {'email': email, 'displayName': 'Owned signup'})
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            letters = mailbox.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
            messages = [m for m in letters if m['to'] == email and m['subject'] == 'Confirm your email']
            if messages:
                break
            time.sleep(0.5)
        else:
            raise e.Failure('No signup confirmation in the owned mailbox')
        tokens = re.findall(r'https://app\.harness\.invalid/\?token=([A-Za-z0-9_-]{43})(?=\s|$)', messages[0]['body'])
        e.require(len(tokens) == 1 and messages[0]['htmlAlternative'], 'Invalid signup email or missing HTML')
        token = tokens[0]
        public.expect('POST', '/api/v1/auth/invitations/accept', 204, {'token': token, 'newPassword': password})
        session = public.expect('POST', '/api/v1/auth/web-sessions', 200,
                                {'email': email, 'password': password}, self.headers()).json()
        actor = str(uuid.UUID(session['userId']))
        public.expect('POST', '/api/v1/auth/invitations/accept', 401, {'token': token, 'newPassword': password})
        e.require(not session.get('mfaVerified'),
                  'Signup did not yield an ordinary native web session')
        return actor, e.Http(self.state['origin'], session['accessToken'], timeout=60)

    def await_active(self, owner, actor, company, operation):
        end = time.monotonic() + 120
        while time.monotonic() < end:
            path = '/api/v1/tenants/' + company + '/operations/' + operation
            if owner.expect('GET', path, 200).json()['state'] == 'SUCCEEDED':
                break
            time.sleep(2)
        else:
            raise e.Failure('FREE did not finish provisioning')
        bound = self.sql('tenant_db', "SELECT count(*) FROM taska.free_eligibility_ledger l "
                         "JOIN taska.tenants t ON t.id=l.bound_tenant_id WHERE t.id='%s' AND "
                         "l.first_user_id='%s' AND l.digest_key_version=1 AND t.lifecycle='ACTIVE';"
                         % (company, actor)).strip()
        e.require(bound == '1', 'Missing active company or marker')

    def scenarios(self):
        initial = e.ASSERTIONS
        public = e.Http(self.state['origin'])
        public.timeout = 60
        for action, body in [('login', {'email': 'fixture@harness.invalid', 'password': 'only-owned'}),
                             ('refresh', {'refreshToken': 'only-owned'})]:
            error = public.expect('POST', '/api/v1/auth/' + action, 403, body).json()
            e.require(error['code'] == 'SESSION_REQUIRED' and 'accessToken' not in error,
                      'Classic issuance unexpectedly allowed')
        root = '/api/v1/tenants'
        actor = self.user('owned-free@harness.invalid')
        owner = self.global_client(actor)
        t.wait_protected_read(owner, root, 200)
        t.wait_protected_read(public, '/api/v1/billing/plans?limit=1', 200)
        catalog = public.expect('GET', '/api/v1/billing/plans?limit=100', 200).json()
        free = [item['id'] for item in catalog['items'] if item['kind'] == 'FREE']
        e.require(len(free) == 1, 'Expected one published FREE plan in the local billing catalog')
        body = {'name': 'Owned FREE creation', 'planVersionId': free[0]}
        e.require(self.counts() == '0|0', 'Fresh fixture expected')
        error = owner.expect('POST', root, 422, body, self.headers()).json()
        e.require(error['code'] == 'CONFIRMATION_REQUIRED' and self.counts() == '0|0',
                  'Unverified identity consumed an opportunity')
        actor, owner = self.signup(public, 'owned-first')
        self.assessment.write_text('purpose=FREE_ELIGIBILITY\n')
        error = owner.expect('POST', root, 503, body, self.headers()).json()
        e.require(error['code'] == 'POLICY_NOT_CONFIGURED' and self.counts() == '0|0',
                  'Missing dated approval changed state')
        self.write_purpose()
        key = self.headers()
        created = owner.expect('POST', root, 202, body, key).json()
        replay = owner.expect('POST', root, 202, body, key).json()
        company, operation = created['tenant']['id'], created['operation']['id']
        e.require(replay['tenant']['id'] == company and replay['operation']['id'] == operation
                  and created['tenant']['creationKind'] == 'FREE', 'Replay failed')
        self.await_active(owner, actor, company, operation)
        error = owner.expect('POST', root, 409, {**body, 'name': 'Second owned FREE'}, self.headers()).json()
        e.require(error['code'] == 'FREE_ELIGIBILITY_USED' and self.counts() == '1|1',
                  'Second FREE consumed another opportunity')
        other_actor, other = self.signup(public, 'owned-second')
        result = other.expect('POST', root, 202, {**body, 'name': 'Independent FREE'}, self.headers()).json()
        foreign, second = result['tenant']['id'], result['operation']['id']
        self.await_active(other, other_actor, foreign, second)
        e.require(foreign != company and self.counts() == '2|2', 'Companies or identities were conflated')
        for client, own, denied_company, denied_operation in [(owner, company, foreign, second),
                                                            (other, foreign, company, operation)]:
            listing = client.expect('GET', root, 200).json()['items']
            e.require([item['id'] for item in listing] == [own], 'Foreign company in owner listing')
            client.expect('GET', root + '/' + denied_company + '/operations/' + denied_operation, 404)
        return {'classicDenied': 'PASS', 'primaryProof': 'PASS', 'approvalFence': 'PASS',
                'nativeSignupAndLogin': 'PASS', 'twoIndependentCompanies': 'PASS',
                'freeProvisioningAndReplay': 'PASS', 'singleOpportunity': 'PASS',
                'testCount': e.ASSERTIONS - initial}


if __name__ == '__main__':
    t.main(local_cls=NativeRolloutLocal, description=__doc__, scenario='native-rollout',
           store_factory=management_store)
