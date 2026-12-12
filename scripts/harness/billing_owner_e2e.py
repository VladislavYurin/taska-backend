"""TAS-574. Подписанные команды владельца в изолированном стеке без связи с PSP."""
import base64
import hashlib
import secrets
from pathlib import Path
import tempfile
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal


class BillingOwnerLocal(BillingProfileLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'billing-service':
            env['BILLING_CATALOG_CURSOR_KEY'] = base64.b64encode(secrets.token_bytes(32)).decode()

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb in ('ListSubscriptionPeriods', 'ChangeSubscriptionPlan', 'CancelSubscriptionRenewal',
                     'ResumeSubscriptionRenewal', 'SetAutopayConsent', 'ListInvoices', 'CreateInvoice',
                     'GetInvoice'):
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb,
                      verb[0].lower() + verb[1:], ['WEB_TENANT', 'WEB_GLOBAL'],
                      ['read'] if verb.startswith(('List', 'Get')) else ['read', 'write'])
        self.refresh()

    def scenarios(self):
        result = super().scenarios()
        tenant, owner, admin, scoped = self.profile_fixture
        path = '/api/v1/tenants/' + tenant + '/billing/'
        for suffix in ('invoices', 'periods'):
            resource = path + suffix
            empty = self.uncached(owner.expect('GET', resource, 200))
            e.require(empty.get('items') == [], 'Unexpected initial financial history')
            admin.expect('GET', resource, 403)
            owner.expect('GET', resource.replace(tenant, str(uuid.uuid4())), 403)
            e.require(self.uncached(scoped.expect('GET', resource, 200)) == empty, 'Admin history mismatch')
        owner.expect('PUT', path + 'autopay', 428, {'consent': False, 'confirmed': True},
                     {'Idempotency-Key': str(uuid.uuid4())})
        owner.expect('POST', path + 'invoices', 400,
                     {'purpose': 'PLAN_CHANGE', 'currency': 'EUR', 'paymentMethod': 'WIRE',
                      'planVersionId': str(uuid.uuid4()), 'billingProfileVersion': '3', 'amount': 1},
                     {'Idempotency-Key': str(uuid.uuid4())})
        invoices = self.uncached(owner.expect('GET', path + 'invoices', 200))
        e.require(invoices['items'] == [], 'Rejected command mutated invoices')
        result.update({'ownerBillingHistory': 'PASS', 'ownerBillingMutationGuards': 'PASS'})
        return result


def owner_store(root):
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-billing-owner-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='billing-owner', local_cls=BillingOwnerLocal, store_factory=owner_store)
