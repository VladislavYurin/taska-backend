"""TAS-630: локальный REST/RPC/Root/БД; конфликт профиля и права после передачи владения."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal
from tenant_ownership_e2e import TenantOwnershipLocal


class BillingProfileConflictLocal(TenantOwnershipLocal):
    sandbox_market = BillingProfileLocal.sandbox_market
    uncached = staticmethod(BillingProfileLocal.uncached)

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'api-gateway':
            props['taska.rpc.trust.billing-port'] = '9090'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb, scopes in (('Get', ['read']), ('Put', ['read', 'write'])):
            self.edge('api-gateway', 'billing-service',
                      'ru.taska.b2b.v1.BillingService/' + verb + 'BillingProfile',
                      verb.lower() + 'BillingProfile', ['WEB_TENANT', 'WEB_GLOBAL'], scopes)
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.MerchantConfigurationService/ResolveMerchantConfiguration',
                  'resolveMerchantConfiguration', ['SERVICE'], ['read', 'commercial:resolve'],
                  'billing', 'NONE')
        self.refresh()

    def profile_state(self, tenant):
        return self.sql('billing_db', """
            SELECT jsonb_build_object('profile',
              (SELECT to_jsonb(p) FROM taska.billing_profiles p WHERE tenant_id='%s'),
              'receipts', (SELECT jsonb_agg(to_jsonb(r) ORDER BY key)
                FROM taska.billing_profile_receipts r WHERE tenant_id='%s'));
            """ % (tenant, tenant)).strip()

    @staticmethod
    def refusal(response, status, code):
        body = response.json()
        e.require(response.status == status and body.get('code') == code
                  and body.get('message') == code and body.get('details') == {'code': code}, 'Неверный код отказа профиля')
        e.require('buyer' not in body and 'version' not in body,
                  'Отказ раскрыл профиль покупателя')
        return body

    def scenarios(self):
        initial_assertions = e.ASSERTIONS
        owner_id, clients = self.seed()
        tenant, owner = clients[0]
        neighbor, _ = clients[1]
        owner.timeout = 20
        self.paid(tenant)
        self.sandbox_market(owner_id)
        path = '/api/v1/tenants/' + tenant + '/billing/profile'
        t.wait_protected_read(owner, path, 200)
        buyer = {'kind': 'CONSUMER', 'name': 'Тестовый покупатель',
                 'email': 'fixture@harness.invalid',
                 'address': {'country': 'ES', 'postalCode': '28001',
                             'city': 'Madrid', 'line1': 'Тестовая улица'}}
        payload = {'buyer': buyer}
        key = self.headers('0')
        first = self.uncached(owner.expect('PUT', path, 200, payload, key))
        e.require(first['version'] == '1' and first['buyer'] == buyer, 'Профиль не создан')
        before, adjacent = self.profile_state(tenant), self.profile_state(neighbor)

        # Финансовый fence задаётся только в БД собственного Compose project.
        operation = str(uuid.uuid4())
        self.sql('billing_db', "UPDATE taska.subscriptions SET ownership_transfer_id='%s',"
                 "ownership_transfer_until=clock_timestamp()+interval '10 minutes' WHERE tenant_id='%s';"
                 % (operation, tenant))
        try:
            self.refusal(owner.expect('GET', path, 409), 409, 'OWNERSHIP_TRANSFER_PENDING')
            self.refusal(owner.expect('PUT', path, 409, payload, self.headers('1')),
                         409, 'OWNERSHIP_TRANSFER_PENDING')
            self.refusal(owner.expect('PUT', path, 409, payload, key),
                         409, 'OWNERSHIP_TRANSFER_PENDING')
            e.require(self.profile_state(tenant) == before, 'Отказ изменил buyer/version/receipts')
        finally:
            self.sql('billing_db', "UPDATE taska.subscriptions SET ownership_transfer_id=NULL,"
                     "ownership_transfer_until=NULL WHERE tenant_id='%s' AND ownership_transfer_id='%s';"
                     % (tenant, operation))
        e.require(self.uncached(owner.expect('GET', path, 200)) == first,
                  'Снятие fence изменило профиль')
        changed = {'buyer': dict(buyer, name='Другой тестовый покупатель')}
        self.refusal(owner.expect('PUT', path, 412, changed, self.headers('0')),
                     412, 'VERSION_CONFLICT')
        self.refusal(owner.expect('PUT', path, 409, changed, key),
                     409, 'IDEMPOTENCY_CONFLICT')
        e.require(self.profile_state(tenant) == before, 'Другой конфликт изменил профиль')

        target = self.user('profile-transfer-target@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)"
                 " VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, target))
        ordinary = self.web_client(target, tenant)
        self.refusal(ordinary.expect('GET', path, 403), 403, 'OWNER_REQUIRED')
        transfer = owner.expect('POST', '/api/v1/tenants/' + tenant + '/ownership-transfer', 200,
                                {'newOwnerUserId': target, 'confirmed': True}, self.headers('1')).json()
        e.require(transfer['ownerId'] == target and transfer['ownerVersion'] == '2',
                  'Передача владения не завершилась')
        self.refusal(owner.expect('GET', path, 403), 403, 'OWNER_REQUIRED')
        self.refusal(owner.expect('PUT', path, 403, payload, self.headers('1')), 403, 'OWNER_REQUIRED')
        current = self.web_client(target, tenant, 2)
        current.timeout = 20
        empty = self.uncached(current.expect('GET', path, 200))
        e.require(empty['version'] == '2' and 'buyer' not in empty,
                  'Передача не очистила прежние реквизиты')
        updated = self.uncached(current.expect('PUT', path, 200, changed, self.headers('2')))
        e.require(updated['version'] == '3' and updated['buyer'] == changed['buyer'],
                  'Новый владелец не может изменить профиль')
        e.require(self.profile_state(neighbor) == adjacent, 'Изменился профиль соседней компании')
        return {'pendingReadAndWrite': 'PASS', 'pendingReplay': 'PASS',
                'profileAndReceiptsPreserved': 'PASS', 'existingConflicts': 'PASS',
                'ownershipTransferAndRights': 'PASS', 'neighborUnchanged': 'PASS',
                'testCount': e.ASSERTIONS - initial_assertions}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='billing-profile-conflict', local_cls=BillingProfileConflictLocal)
