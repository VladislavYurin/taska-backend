"""TAS-576. Проверка актуальных полномочий Root при управлении продлением."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_owner_e2e import BillingOwnerLocal, owner_store


class SubscriptionAuthorityLocal(BillingOwnerLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantPaymentStateService/GetTenantPaymentState',
                  'getTenantPaymentState', ['SERVICE'], ['write'], 'billing')
        self.refresh()

    def scenarios(self):
        result = super().scenarios()
        tenant, owner, admin, _ = self.profile_fixture
        self.sql('billing_db', """
            UPDATE taska.subscriptions SET selected_plan_version_id=p.id,selected_terms_snapshot=to_jsonb(p),
              mode='PAID',renewal_enabled=true FROM taska.catalog_plan_versions p
              WHERE tenant_id='%s' AND p.id='00000000-0000-8000-8000-000000000002';
            """ % tenant)
        base = '/api/v1/tenants/' + tenant + '/billing/'
        route = base + 'renewal-cancellation'
        key = self.headers('1')
        body = {'confirmed': True}
        admin.expect('PUT', route, 403, body, key)
        first = self.uncached(owner.expect('PUT', route, 200, body, key))
        again = self.uncached(owner.expect('PUT', route, 200, body, key))
        e.require(first == again and first['version'] == '2' and first['renewalCancelled'],
                  'Cancellation or replay did not preserve the current version')
        owner.expect('PUT', base + 'autopay', 503,
                     {'consent': True, 'paymentMethodId': str(uuid.uuid4()),
                      'termsVersion': 'unconfigured', 'confirmed': True}, self.headers('2'))
        resumed = self.uncached(owner.expect('DELETE', route, 200, None, self.headers('2')))
        e.require(resumed['version'] == '3' and not resumed['renewalCancelled'],
                  'Unexpected subscription change after a denied payment command')
        return dict(result, subscriptionOwnerProof='PASS', subscriptionReplay='PASS',
                    closedAutopayConsent='PASS')


if __name__ == '__main__':
    t.main(description=__doc__, scenario='subscription-authority', local_cls=SubscriptionAuthorityLocal,
           store_factory=owner_store)
