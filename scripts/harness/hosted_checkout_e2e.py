"""TAS-575. Проверка защищённого checkout без платёжного адаптера и вызовов PSP."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_owner_e2e import owner_store
from billing_profile_e2e import BillingProfileLocal


class HostedCheckoutLocal(BillingProfileLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb, scopes in (('CreateCheckout', ['read', 'write']), ('GetCheckout', ['read'])):
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb,
                      verb[0].lower() + verb[1:], ['WEB_TENANT'], scopes)
        self.refresh()

    def scenarios(self):
        result = super().scenarios()
        tenant, owner, admin, scoped = self.profile_fixture
        base = '/api/v1/tenants/' + tenant + '/billing/'
        create = base + 'invoices/' + str(uuid.uuid4()) + '/checkout'
        get = base + 'checkout/' + str(uuid.uuid4())
        key = {'Idempotency-Key': str(uuid.uuid4())}
        body = {'returnTarget': 'BILLING', 'confirmed': True}
        admin.expect('POST', create, 403, body, key)
        admin.expect('GET', get, 403)
        owner.expect('GET', get.replace(tenant, str(uuid.uuid4())), 403)
        for method, path, payload, headers in [('GET', get, None, None), ('POST', create, body, key)]:
            denied = scoped.expect(method, path, 403, payload, headers).json()
            e.require(denied.get('details', {}).get('code') == 'SCOPE_DENIED',
                      'Administrative session reached checkout')
        missing = owner.expect('GET', get, 404).json()
        e.require(missing.get('details', {}).get('code') == 'RESOURCE_NOT_FOUND',
                  'Wrong missing checkout error')
        owner.expect('POST', create, 400, dict(body, amount=1), key)
        owner.expect('POST', create, 400, dict(body, confirmed=False), key)
        owner.expect('POST', create, 400, dict(body, returnTarget='https://foreign.invalid/'), key)
        for _ in range(2):
            disabled = owner.expect('POST', create, 503, body, key).json()
            e.require(disabled.get('details', {}).get('code') == 'DEPENDENCY_UNAVAILABLE',
                      'Wrong disabled checkout error')
        count = self.sql('billing_db', "SELECT count(*) FROM taska.payment_attempts WHERE tenant_id='%s'" % tenant)
        e.require(count.strip() == '0', 'Disabled checkout wrote an attempt')
        return dict(result, hostedCheckoutOwnership='PASS', hostedCheckoutValidation='PASS',
                    hostedCheckoutDisabled='PASS', hostedCheckoutErrorsAndReplay='PASS')


if __name__ == '__main__':
    t.main(description=__doc__, scenario='hosted-checkout', local_cls=HostedCheckoutLocal, store_factory=owner_store)
