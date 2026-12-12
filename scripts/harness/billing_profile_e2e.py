"""TAS-356. Изолированные реквизиты покупателя, Root и mTLS, без обращения к платёжной системе."""
import json

import e2e as e
import trusted_rpc_e2e as t
from capabilities_e2e import CapabilitiesLocal
from tenant_rename_e2e import TenantRenameLocal


class BillingProfileLocal(CapabilitiesLocal):
    user = TenantRenameLocal.user
    web_client = TenantRenameLocal.web_client
    headers = staticmethod(TenantRenameLocal.headers)
    uncached = staticmethod(TenantRenameLocal.uncached)
    modules = TenantRenameLocal.modules + ('billing-service',)
    identities = t.IDENTITIES + ('billing-service',)

    def edge(self, issuer, audience, rpc, action, kinds, scopes, purpose='USER', mode='BOUND'):
        super().edge(issuer, audience, rpc, action, kinds, scopes, purpose, mode)
        if 'SERVICE' in kinds:
            self.snapshot['edges'][-1]['serviceIdentities'] = [issuer]

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        for service in self.modules:
            props['taska.domain.' + service + '.port'] = '9090'
        if name == 'api-gateway':
            props['taska.rpc.trust.billing-port'] = '9090'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['read', 'write'])
        for verb, scopes in (('Get', ['read']), ('Put', ['read', 'write'])):
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb + 'BillingProfile',
                      verb.lower() + 'BillingProfile', ['WEB_TENANT', 'WEB_GLOBAL'], scopes)
        self.edge('billing-service', 'tenant-service', 'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.MerchantConfigurationService/ResolveMerchantConfiguration',
                  'resolveMerchantConfiguration', ['SERVICE'], ['read', 'commercial:resolve'], 'billing', 'NONE')
        self.refresh()

    def sandbox_market(self, owner):
        fixture = {
            'schemaVersion': 1, 'enabled': True, 'environment': 'COMMERCIAL_ENVIRONMENT_SANDBOX',
            'seller': {'profileVersion': 'owned', 'legalName': 'Owned seller', 'registrationId': 'owned',
                       'taxId': 'test-only', 'addressLine': 'Test only', 'postalCode': '28001',
                       'city': 'Madrid', 'country': 'ES'},
            'markets': [{'country': 'ES', 'buyerType': 'COMMERCIAL_BUYER_CONSUMER',
                         'currency': 'COMMERCIAL_CURRENCY_EUR', 'method': 'COMMERCIAL_METHOD_WIRE',
                         'taxRuleVersion': 'owned', 'documentTemplateVersion': 'owned', 'refundPolicyVersion': 'owned'}],
            'taxRules': [{'version': 'owned', 'label': 'Test only', 'rate': '0.21'}],
            'bank': {'beneficiary': 'Test only', 'iban': 'ES9121000418450200051332', 'bic': 'CAIXESBBXXX',
                     'bankName': 'Test only', 'calendarId': 'WIRE_RETURN_ES_V1', 'calendarVersion': 'owned',
                     'calendarDigest': 'a' * 64, 'fixtureCalendar': True}}
        self.sql('tenant_db', """
            INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)
            VALUES('MERCHANT_CONFIGURATION',2,'JSON','%s'::jsonb,clock_timestamp(),'%s',clock_timestamp());
            """ % (json.dumps(fixture), owner))

    def scenarios(self):
        owner_id, clients = self.seed()
        tenant, owner = clients[0]
        other_tenant, _ = clients[1]
        self.sql('billing_db', """
            INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
            SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
            WHERE id='00000000-0000-8000-8000-000000000001';
            """ % tenant)
        ordinary = self.user('profile-admin@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)"
                 " VALUES('%s','%s','TENANT_ADMIN','ACTIVE');" % (tenant, ordinary))
        admin = self.web_client(ordinary, tenant)
        path = '/api/v1/tenants/' + tenant + '/billing/profile'
        t.wait_protected_read(owner, path, 200)
        empty = self.uncached(owner.expect('GET', path, 200))
        e.require('buyer' not in empty and empty['version'] == '0', 'Unexpected initial buyer')
        buyer = {'kind': 'CONSUMER', 'name': 'Owned buyer', 'email': 'fixture@harness.invalid',
                 'address': {'country': 'ES', 'postalCode': '28001', 'city': 'Madrid', 'line1': 'Test only'}}
        payload = {'buyer': buyer}
        admin.expect('GET', path, 403)
        admin.expect('PUT', path, 403, payload, self.headers('0'))
        owner.expect('GET', path.replace(tenant, other_tenant), 403)
        owner.expect('PUT', path, 503, payload, self.headers('0'))
        self.sandbox_market(owner_id)
        owner.expect('PUT', path, 400, {'buyer': dict(buyer, kind='BUSINESS')}, self.headers('0'))
        owner.expect('PUT', path, 400, {'buyer': dict(buyer, card='invalid')}, self.headers('0'))
        key = self.headers('0')
        first = self.uncached(owner.expect('PUT', path, 200, payload, key))
        e.require(first == {'tenantId': tenant, 'version': '1', 'buyer': buyer, 'policyUnavailable': False,
                            'configuredOptions': [{'currency': 'EUR', 'paymentMethod': 'WIRE'}]},
                  'Unexpected profile projection')
        edited = {'buyer': dict(buyer, name='Changed buyer')}
        owner.expect('PUT', path, 409, edited, key)
        owner.expect('PUT', path, 412, edited, self.headers('0'))
        second = self.uncached(owner.expect('PUT', path, 200, edited, self.headers('1')))
        e.require(self.uncached(owner.expect('PUT', path, 200, payload, key)) == first, 'Replay changed')
        e.require(self.uncached(owner.expect('GET', path, 200)) == second and second['version'] == '2',
                  'Replay reverted buyer')
        admin.expect('GET', path, 403)
        platform = self.user('profile-global@harness.invalid', 'GLOBAL_ADMIN')
        self.web_client(platform).expect('GET', path, 403)
        scoped = self.web_client(platform, assurance='ADMIN_EMAIL_MFA')
        e.require(self.uncached(scoped.expect('GET', path, 200)) == second, 'Admin read mismatch')
        third = self.uncached(scoped.expect('PUT', path, 200, payload, self.headers('2')))
        e.require(third['version'] == '3' and self.uncached(owner.expect('GET', path, 200)) == third,
                  'Admin update invisible to owner')
        self.profile_fixture = tenant, owner, admin, scoped
        return {'billingProfileScopedAdmin': 'PASS',
                'billingProfileOwnerBoundary': 'PASS', 'billingProfileMerchantPolicy': 'PASS',
                'billingProfileVersionAndReplay': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='billing-profile', local_cls=BillingProfileLocal)
