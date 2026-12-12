"""TAS-461 owned local REST/mTLS/PostgreSQL and private SMTP deletion acceptance.

Inherits email-change, plan-terms, recovery and notification regressions.
Telegram transport/binding races use PostgreSQL with fake transport tests;
this runner does not claim an external Telegram-provider send or physical erasure.
Флаг --focused запускает сценарий удаления аккаунта на отдельной фикстуре.
"""
import argparse
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
import e2e as e
import trusted_rpc_e2e as t
from account_email_change_e2e import AccountEmailChangeLocal
from account_profile_e2e import AccountProfileLocal


class AccountDeletionLocal(AccountEmailChangeLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props['taska.b2b.account-security.dispatch-enabled'] = 'true'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.'
        for method, action, scope in (
                ('Prerequisites', 'getAccountDeletionPrerequisites', 'account-security:read'),
                ('Start', 'createAccountDeletionChallenge', 'account-security:write'),
                ('Confirm', 'deleteAccount', 'account-security:write')):
            self.edge('api-gateway', 'auth-service', base + 'AccountDeletionService/' + method,
                      action, ['SERVICE'], [scope], 'ACCOUNT_SECURITY', 'NONE')
        for method, action in (('Prerequisites', 'getAccountOffboardingPrerequisites'),
                               ('CloseAdmission', 'closeAccountAdmission'),
                               ('AdvanceCleanup', 'advanceAccountCleanup'),
                               ('ReleaseAdmission', 'releaseAccountAdmission')):
            self.edge('auth-service', 'tenant-service', base + 'AccountOffboardingService/' + method,
                      action, ['SERVICE'], ['account-security:offboard'], 'ACCOUNT_SECURITY', 'NONE')
        self.edge('auth-service', 'issue-service', base + 'AssignmentCleanupService/ClearAssignments',
                  'clearAccountAssignments', ['SERVICE'], ['account-security:offboard'], 'ACCOUNT_SECURITY', 'BOUND')
        self.edge('auth-service', 'notification-service', base + 'AccountDeletionChannelsService/Read',
                  'getAccountDeletionChannels', ['SERVICE'], ['account-security:channels'],
                  'ACCOUNT_SECURITY', 'NONE')
        self.edge('auth-service', 'auth-service', base + 'AccountDeletionService/RunOutbox',
                  'runAccountDeletionOutbox', ['SERVICE'], ['account-security:dispatch'],
                  'ACCOUNT_SECURITY', 'NONE')
        self.refresh()

    def deletion_code(self, email):
        self.probe('accountDeletionOutbox', 'auth-service', targetService='auth-service',
                   purpose='ACCOUNT_SECURITY')
        self.probe('runAccount', 'notification-service', purpose='NOTIFICATION_DELIVERY')
        messages = [m for m in self.mailbox() if email in m['to'] and 'удаления аккаунта' in m['subject']]
        e.require(bool(messages), 'Owned deletion code was not delivered')
        codes = re.findall(r'(?<!\d)\d{8}(?!\d)', messages[-1]['body'])
        e.require(len(codes) == 1, 'Expected one bounded account deletion code')
        return codes[0]

    def deletion_user(self, tenant=None):
        user = str(uuid.uuid4())
        email = 'delete-' + user + '@harness.invalid'
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status) VALUES('%s','%s','Deletion fixture','ACTIVE');" % (user, email))
        if tenant is not None:
            self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, user))
        return user, email, AccountProfileLocal.global_client(self, user)

    def scenarios(self):
        report = super().scenarios()
        report.update(self.deletion_scenarios(self.notification_fixture['tenant_b']))
        return report

    def deletion_scenarios(self, tenant):
        report = {}
        root = '/api/v1/account/'
        e.Http(self.state['origin']).expect('GET', root + 'deletion-prerequisites', 401)
        user, email, client = self.deletion_user(tenant)
        tenant_client, _ = self.member_client(tenant, user, 1)
        independent, _, independent_client = self.deletion_user()
        t.wait_protected_read(client, root + 'deletion-prerequisites', 200)
        p = client.expect('GET', root + 'deletion-prerequisites', 200).json()
        e.require(p['allowed'] and p['policyReady'] and p['ownedTenantCount'] == '0' and p['lastAdminTenantCount'] == '0'
                  and [c['channel'] for c in p['channels']] == ['EMAIL'],
                  'Prerequisites did not return the ready delivery channels and global counts')
        report['onlyReadyDeletionChannels'] = 'PASS'
        empty = independent_client.expect('GET', root + 'deletion-prerequisites', 200).json()
        e.require(empty['allowed'] and empty['ownedTenantIds'] == [], 'Empty account prerequisites were not successful')
        owner, _, owner_client = self.deletion_user()
        owned_tenant = str(uuid.uuid4())
        self.sql('tenant_db', "BEGIN; INSERT INTO taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id) SELECT '%s','Owned deletion gate','%s','DELETING','FREE',plan_version_id,'%s',decode(repeat('00',32),'hex'),'%s' FROM taska.tenants WHERE id='%s'; INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','TENANT_ADMIN','ACTIVE'); COMMIT;" % (owned_tenant, owner, owner, str(uuid.uuid4()), tenant, owned_tenant, owner))
        self.sql('tenant_db', "UPDATE taska.tenants SET lifecycle='PROVISIONING' WHERE id='%s';" % owned_tenant)
        provisioning = owner_client.expect('GET', root + 'deletion-prerequisites', 200).json()
        e.require(not provisioning['allowed'] and provisioning['ownedTenants'][0]['resolutions'] == [], 'PROVISIONING still suggests an impossible cancellation')
        self.sql('tenant_db', "UPDATE taska.tenants SET lifecycle='DELETING' WHERE id='%s';" % owned_tenant)
        blocked = owner_client.expect('GET', root + 'deletion-prerequisites', 200).json()
        e.require(not blocked['allowed'] and blocked['reason'] == 'OWNER_MEMBERSHIP_PROTECTED'
                  and blocked['ownedTenants'][0]['resolutions'] == ['WAIT_FOR_DELETION'], 'DELETING did not block the account owner')
        owner_client.expect('POST', root + 'deletion-challenges', 409, {'channel': 'EMAIL'}, self.mutation_key())
        # Authoritative terminal-state fixture; this does not simulate company cleanup.
        self.sql('tenant_db', "UPDATE taska.tenants SET lifecycle='DELETED' WHERE id='%s';" % owned_tenant)
        e.require(owner_client.expect('GET', root + 'deletion-prerequisites', 200).json()['allowed'], 'DELETED fixture still blocked account deletion')
        client.expect('POST', root + 'deletion-challenges', 409, {'channel': 'TELEGRAM'}, self.mutation_key())
        key = self.mutation_key()
        c = client.expect('POST', root + 'deletion-challenges', 201, {'channel': 'EMAIL'}, key).json()
        e.require(client.expect('POST', root + 'deletion-challenges', 201, {'channel': 'EMAIL'}, key).json() == c, 'Challenge replay changed identity')
        e.require(c['purpose'] == 'DELETE_ACCOUNT' and 'code' not in c and 'secret' not in c, 'Challenge exposed private code')
        code = self.deletion_code(email)
        wrong = '00000000' if code != '00000000' else '11111111'
        bad_key = self.mutation_key()
        body = {'challengeId': c['challengeId'], 'code': wrong, 'confirmed': True}
        for _ in range(2):
            error = tenant_client.expect('POST', root + 'deletion', 400, body, bad_key).json()
            e.require(error['code'] == 'VALIDATION_FAILED' and error['violations'][0]['field'] == 'code' and error['violations'][0]['code'] == 'MISMATCH', 'Wrong code error lost its field')
        e.require(self.sql('auth_db', "SELECT attempts FROM taska.account_deletion_challenges WHERE id='%s';" % c['challengeId']).strip() == '1', 'Same-key retry consumed another attempt')
        body['code'] = code
        confirm_key = self.mutation_key()
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(lambda _: tenant_client.expect('POST', root + 'deletion', 202, body, confirm_key).json(), range(2)))
        e.require(responses[0] == responses[1] and responses[0]['state'] == 'RUNNING', 'Concurrent confirmation did not preserve one access-closed operation')
        e.require(tenant_client.expect('POST', root + 'deletion', 202, body, self.mutation_key()).json() == responses[0], 'New-key retry duplicated deletion operation')
        altered = dict(body, code=wrong)
        conflict = tenant_client.expect('POST', root + 'deletion', 409, altered, self.mutation_key()).json()
        e.require(conflict['code'] == 'ACCOUNT_DELETING', 'Changed proof of accepted deletion looked like a dead challenge')
        independent_client.expect('POST', root + 'deletion', 404, body, self.mutation_key())
        client.expect('GET', '/api/v1/users/me', 401)
        tenant_client.expect('GET', '/api/v1/users/me', 401)
        independent_client.expect('GET', '/api/v1/users/me', 200)
        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.account_deletion_operations WHERE user_id='%s' AND access_closed_at IS NOT NULL;" % user).strip() == '1', 'Auth tombstone operation missing/duplicated')
        self.probe('accountDeletionOutbox', 'auth-service', targetService='auth-service', purpose='ACCOUNT_SECURITY')
        deadline = time.monotonic() + 85
        while self.sql('auth_db', "SELECT count(*) FROM taska.account_deletion_operations WHERE user_id='%s' "
                       "AND state='ANONYMIZING' AND steps->>'assignments'='CLEARED' AND steps->>'free'='MINIMIZED';"
                       % user).strip() != '1':
            if time.monotonic() > deadline:
                stage = self.sql('tenant_db', "SELECT state||' pages='||processed_tenants::text "
                                 "FROM taska.account_offboarding WHERE user_id='%s';" % user).strip()
                retry = self.sql('auth_db', "SELECT COALESCE(steps->>'retryCode','WAITING') "
                                 "FROM taska.account_deletion_operations WHERE user_id='%s';" % user).strip()
                raise e.Failure('Missing account cleanup receipt, step %s, code %s' % (stage, retry))
            time.sleep(2)
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.account_offboarding "
                           "WHERE user_id='%s' AND state='COMPLETED' AND processed_tenants=1;" % user).strip() == '1',
                  'Missing tenant cleanup receipt')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_memberships WHERE user_id='%s' "
                           "AND tenant_id='%s' AND status='REMOVED' AND version=2;" % (user, tenant)).strip() == '1',
                  'Expected one membership transition')
        e.require(self.sql('tenant_db', "SELECT count(*) FROM taska.tenants WHERE id='%s' AND lifecycle='ACTIVE';"
                           % tenant).strip() == '1', 'Deletion changed independent company data')
        report['accountDeletionMembershipAndAssignmentReceipts'] = 'PASS'
        report['accountDeletionPrivateCodeWrongAttemptAndWebBoundary'] = 'PASS'
        report['accountDeletionConcurrentSingleOperationLostResponseAndAccessClosure'] = 'PASS'
        report['accountDeletionFenceAndCompanyDataPreservedForCleanup'] = 'PASS'
        report['accountDeletionDeletingOwnerWaitsForDeletedFixture'] = 'PASS'
        delayed, delayed_email, delayed_client = self.deletion_user(tenant)
        delayed_challenge = delayed_client.expect('POST', root + 'deletion-challenges', 201,
                                                 {'channel': 'EMAIL'}, self.mutation_key()).json()
        delayed_body = {'challengeId': delayed_challenge['challengeId'],
                        'code': self.deletion_code(delayed_email), 'confirmed': True}
        delayed_key = self.mutation_key()
        marker = 'owned-deletion-' + delayed[:8]
        with ThreadPoolExecutor(max_workers=1) as pool:
            locked = pool.submit(self.sql, 'tenant_db', "BEGIN; SET LOCAL application_name='%s'; SELECT id FROM taska.tenants WHERE id='%s' FOR UPDATE; SELECT pg_sleep(8); COMMIT;" % (marker, tenant))
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if self.sql('tenant_db', "SELECT count(*) FROM pg_stat_activity WHERE application_name='%s' AND wait_event='PgSleep';" % marker).strip() == '1':
                    break
                time.sleep(0.1)
            else:
                raise e.Failure('Owned tenant-lock fixture did not become ready')
            unknown = delayed_client.expect('POST', root + 'deletion', 504, delayed_body, delayed_key).json()
            e.require(unknown['details']['outcome'] == 'UNKNOWN', 'Ambiguous timeout lost its outcome')
            rejected_start = delayed_client.expect('POST', root + 'deletion-challenges', 409,
                                                   {'channel': 'EMAIL'}, self.mutation_key()).json()
            e.require(rejected_start['code'] == 'ACCOUNT_DELETING', 'Pending deletion exposed an undeclared error code')
            locked.result()
        self.probe('accountDeletionOutbox', 'auth-service', targetService='auth-service', purpose='ACCOUNT_SECURITY')
        recovered = delayed_client.expect('POST', root + 'deletion', 202, delayed_body, delayed_key).json()
        e.require(delayed_client.expect('POST', root + 'deletion', 202, delayed_body,
                                       self.mutation_key()).json() == recovered, 'Ambiguous timeout retry changed operation')
        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.account_deletion_operations WHERE user_id='%s';" % delayed).strip() == '1', 'Ambiguous timeout created another intent')
        delayed_client.expect('GET', '/api/v1/users/me', 401)
        report['accountDeletionAmbiguous504AndDurableRecovery'] = 'PASS'
        return report


class AccountDeletionFocusedLocal(AccountDeletionLocal):
    def scenarios(self):
        _, tenants = self.seed()
        return self.deletion_scenarios(tenants[0][0])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument('--focused', action='store_true')
    options, remaining = parser.parse_known_args()
    t.main(
        description=__doc__,
        scenario='account-deletion-focused' if options.focused else 'account-deletion',
        local_cls=AccountDeletionFocusedLocal if options.focused else AccountDeletionLocal,
        argv=remaining,
    )
