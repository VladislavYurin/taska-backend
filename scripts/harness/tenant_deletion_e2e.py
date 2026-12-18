"""TAS-373. One owner command, private OTP and durable renewal stop on owned fixtures."""
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import e2e as e
import trusted_rpc_e2e as t
from account_deletion_e2e import AccountDeletionLocal


class TenantDeletionLocal(AccountDeletionLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'auth-service':
            props['taska.b2b.tenant-confirmation.dispatch-ms'] = '500'
        if name == 'tenant-service':
            props['taska.tenant.deletion-poll-ms'] = '500'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.'
        for method in ('GetTenant', 'CreateTenantDeletionChallenge', 'DeleteTenant'):
            self.edge('api-gateway', 'tenant-service', base + 'TenantService/' + method,
                      method[0].lower() + method[1:], ['WEB_TENANT'], ['read', 'write'])
        for method in ('Start', 'Consume'):
            self.edge('tenant-service', 'auth-service', base + 'TenantConfirmationService/' + method,
                      method.lower() + 'TenantConfirmation', ['SERVICE'], ['tenant:confirm'], 'ACCOUNT_SECURITY')
        for service, method, action in (
                ('tenant-service', 'TenantDeletionLifecycle/Advance', 'advanceTenantDeletion'),
                ('billing-service', 'TenantBillingClosureService/StopRenewal', 'stopTenantRenewal')):
            self.edge('tenant-service', service, base + method, action,
                      ['SERVICE'], ['tenant:close'], 'TENANT_CLEANUP')
        self.refresh()

    def before_closure(self, actor, clients):
        pass

    def scenarios(self):
        actor, clients = self.seed()
        tenant, owner = clients[0]
        other_tenant, other = clients[1]
        owner.timeout = other.timeout = 90
        for company, client in clients:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,"
                     "selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p "
                     "WHERE id='00000000-0000-8000-8000-000000000001';" % company)
            # No mutations are retried. Cold mTLS on the multi-service fixture can take several probes.
            for probe in range(3):
                try:
                    t.wait_protected_read(client, '/api/v1/tenants/' + company, 200)
                    break
                except e.Blocked as exc:
                    if probe == 2 or 'readiness deadline exceeded' not in str(exc):
                        raise
        self.before_closure(actor, clients)
        root = '/api/v1/tenants/' + tenant
        request = {'channel': 'EMAIL'}
        key = {'Idempotency-Key': str(uuid.uuid4())}
        challenge = owner.expect('POST', root + '/deletion-challenges', 201, request, key).json()
        e.require(challenge['purpose'] == 'DELETE_TENANT', 'Wrong challenge purpose')
        e.require(challenge == owner.expect('POST', root + '/deletion-challenges', 201, request, key).json(),
                  'Challenge replay changed')
        deadline = time.monotonic() + 60
        while not self.sql('notification_db', "SELECT count(*) FROM taska.account_private_deliveries "
                           "WHERE purpose='DELETE_TENANT';").strip() == '1':
            e.require(time.monotonic() < deadline, 'Missing private tenant delivery')
            time.sleep(1)
        deadline = time.monotonic() + 130
        while True:
            state = self.sql('notification_db', "SELECT status,attempts,coalesce(last_error,'NONE'),"
                             "next_attempt_at<=clock_timestamp() FROM taska.account_private_deliveries "
                             "WHERE purpose='DELETE_TENANT';").strip()
            status, attempts, error, due = state.split('|')
            if status == 'DELIVERED':
                break
            e.require(status in ('PENDING','ACCEPTED') and time.monotonic() < deadline,
                      'Private delivery ended with %s after %s attempts (%s)' % (status, attempts, error))
            if due == 't':
                self.probe('runAccount', 'notification-service', purpose='NOTIFICATION_DELIVERY')
            time.sleep(1)
        messages = [m for m in self.mailbox() if m['htmlAlternative'] and 'Confirm company deletion' in m['subject']]
        e.require(len(messages) == 1, 'Expected one deletion notification, received %s messages' % len(messages))
        e.require('Company: “Owned”.' in messages[0]['body']
                  and tenant not in messages[0]['body'], 'Deletion email lost its trusted company name')
        codes = re.findall(r'(?<!\d)\d{8}(?!\d)', messages[0]['body'])
        e.require(len(codes) == 1, 'Expected one confirmation')
        code = codes[0]
        action = {'confirmed': True, 'confirmedName': 'Owned', 'challengeId': challenge['challengeId'], 'code': code}
        def mutation():
            return {'Idempotency-Key': str(uuid.uuid4()), 'If-Match': '"1"'}
        wrong = '00000000' if code != '00000000' else '11111111'
        owner.expect('POST', root + '/deletion', 422, dict(action, code=wrong), mutation())
        other_root = '/api/v1/tenants/' + other_tenant
        other_name = other.expect('GET', other_root, 200).json()['name']
        other.expect('POST', other_root + '/deletion', 422,
                     dict(action, confirmedName=other_name), mutation())
        e.require(self.sql('tenant_db', 'SELECT count(*) FROM taska.tenant_deletions;').strip() == '0',
                  'Rejected command mutated a company')
        header = mutation()
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(lambda _: owner.request('POST', root + '/deletion', action, header), range(2)))
        e.require(all(r.status == 202 for r in responses), 'Concurrent confirmation statuses %s'
                  % [r.status for r in responses])
        operation = responses[0].json()
        e.require(operation['id'] == responses[1].json()['id'] and operation['type'] == 'DELETE_TENANT',
                  'Deletion created two operations')
        deadline = time.monotonic() + 60
        while self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_deletions WHERE tenant_id='%s' AND "
                       "billing_stopped AND NOT pending_finance;" % tenant).strip() != '1':
            e.require(time.monotonic() < deadline, 'Missing billing receipt')
            time.sleep(1)
        e.require(self.sql('billing_db', "SELECT count(*) FROM taska.subscriptions WHERE renewal_cancelled "
                           "AND tenant_id='%s';" % tenant).strip() == '1', 'Renewal not stopped')
        other.expect('GET', other_root, 200)
        e.require(self.sql('auth_db', "SELECT status FROM taska.users WHERE id='%s';" % actor).strip() == 'ACTIVE',
                  'Company deletion changed global account')
        return {'challengeReplay': 'PASS', 'delivery': 'PASS', 'invalidAndCrossCompany': 'PASS',
                'oneOperation': 'PASS', 'renewalStopped': 'PASS', 'otherCompanyAndGlobalAccount': 'PASS'}


if __name__ == '__main__':
    t.main(scenario='tenant-deletion', local_cls=TenantDeletionLocal)
