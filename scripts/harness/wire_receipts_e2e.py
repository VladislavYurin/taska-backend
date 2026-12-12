"""TAS-357, TAS-484. Административная очередь WIRE в локальном режиме SANDBOX без обращения в банк."""
import hashlib
import tempfile
import uuid
from pathlib import Path

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal


class WireLocal(BillingProfileLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'billing-service':
            env['BILLING_WIRE_ACCOUNT_REFERENCE'] = 'owned-statement'
            env['BILLING_WIRE_ENVIRONMENT'] = 'SANDBOX'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        service = 'ru.taska.b2b.v1.WireReceiptService/'
        for rpc in ('ListWireReceipts', 'RecordWireReceipt', 'ListUnmatchedWireReceipts',
                    'AppendWireEvidenceRefinement', 'ConfirmWireReceipt',
                    'RecordUnmatchedWireReceipt', 'AssignUnmatchedWireReceipt'):
            action = rpc[:1].lower() + rpc[1:]
            self.edge('api-gateway', 'billing-service', service + rpc, action, ['WEB_GLOBAL'],
                      ['tenants:select'], mode='NONE')
            if not rpc.startswith('List') and rpc != 'RecordUnmatchedWireReceipt':
                self.edge('api-gateway', 'billing-service', service + rpc, action, ['WEB_GLOBAL'],
                          ['read', 'write'])
        self.refresh()

    def scenarios(self):
        owner, _ = self.seed()
        ordinary = self.web_client(owner)
        admin_id = self.user('wire-admin@harness.invalid', 'GLOBAL_ADMIN')
        admin = self.web_client(admin_id, assurance='ADMIN_EMAIL_MFA')
        path = '/api/v1/admin/billing/wire-receipts'
        queue = '/api/v1/admin/billing/unmatched-wire-receipts'
        t.wait_protected_read(admin, path, 200)
        ordinary.expect('GET', path, 403)
        ordinary.expect('GET', queue, 403)
        e.require(not self.uncached(admin.expect('GET', path, 200))['items'], 'Nonempty isolated register')
        body = {'bankReference': 'entry-' + str(uuid.uuid4()), 'providerAccountId': 'owned-statement',
                'amount': {'amountMinor': '2000', 'currency': 'EUR', 'exponent': 2},
                'occurredPrecision': 'DAY', 'occurredNotBefore': '2025-03-10T00:00:00Z',
                'occurredBefore': '2025-03-11T00:00:00Z', 'payerRef': 'owned-payer',
                'evidenceReference': 'owned-document'}
        key = {'Idempotency-Key': str(uuid.uuid4())}
        ordinary.expect('POST', path, 403, body, key)
        admin.expect('POST', path, 400, body)
        first = self.uncached(admin.expect('POST', path, 201, body, key))
        e.require(first['state'] == 'MANUAL_REVIEW' and first['unallocated'] == body['amount']
                  and 'occurredAt' not in first and 'reconciliationTargetAt' not in first, 'Unidentified transfer became confirmed')
        repeated = self.uncached(admin.expect('POST', path, 201, body, key))
        e.require(repeated == first, 'A repeated receipt created extra principal')
        admin.expect('POST', path, 409, dict(body, bankReference='another-entry'), key)
        refinement = {'confirmed': True, 'occurredPrecision': 'EXACT', 'occurredAt': '2025-03-10T12:15:00Z',
                      'payerRef': 'owned-payer', 'digest': 'a' * 64, 'evidenceRef': 'owned-refinement'}
        proof = self.uncached(admin.expect('POST', path + '/' + first['id'] + '/evidence-refinements',
                                           201, refinement, {'Idempotency-Key': str(uuid.uuid4())}))
        e.require(proof['sourceFactId'] == first['id'], 'Wrong refinement source')
        items = self.uncached(admin.expect('GET', queue, 200))['items']
        e.require(len(items) == 1 and items[0]['id'] == first['id']
                  and items[0]['state'] == 'UNMATCHED'
                  and items[0]['reconciliationTargetAt'] == '2025-03-11T12:15:00Z', 'Unassigned balance missing')
        e.require(self.sql('billing_db', 'SELECT count(*) FROM taska.payment_allocations;').strip() == '0',
                  'Unassigned transfer created an allocation')
        unknown = dict(body, bankReference='unknown-' + str(uuid.uuid4()), evidenceDigest='c' * 64)
        del unknown['payerRef']
        key = {'Idempotency-Key': str(uuid.uuid4())}
        ordinary.expect('POST', queue, 403, unknown, key)
        receipt = self.uncached(admin.expect('POST', queue, 201, unknown, key))
        e.require('payerRef' not in receipt and receipt['state'] == 'UNMATCHED'
                  and receipt['evidenceDigest'] == unknown['evidenceDigest'], 'Unknown payer was fabricated')
        e.require(self.uncached(admin.expect('POST', queue, 201, unknown, key)) == receipt,
                  'Replay changed the original document')
        assignment = {'invoiceId': str(uuid.uuid4()), 'payerRef': 'owned-payer', 'confirmed': True,
                      'evidenceReference': 'owned-verified-invoice', 'evidenceDigest': 'd' * 64}
        assign = queue + '/' + receipt['id'] + '/assignment'
        key = {'Idempotency-Key': str(uuid.uuid4())}
        ordinary.expect('POST', assign, 403, assignment, key)
        admin.expect('POST', assign, 400, dict(assignment, confirmed=False), key)
        admin.expect('POST', assign, 404, assignment, key)
        e.require(self.sql('billing_db', 'SELECT count(*) FROM taska.payment_facts;').strip() == '0',
                  'Rejected assignment posted a tenant payment')
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % admin_id)
        admin.expect('GET', queue, 403)
        return {'wireRegisterAccess': 'PASS', 'wireUnmatchedReceipt': 'PASS', 'wireRefinement': 'PASS',
                'wireUnknownPayer': 'PASS', 'wireRefuseAssignment': 'PASS'}


def wire_store(root):
    # Docker Desktop may skip exporting ignored Maven targets after a clean.
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-wire-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='wire-receipts', local_cls=WireLocal, store_factory=wire_store)
