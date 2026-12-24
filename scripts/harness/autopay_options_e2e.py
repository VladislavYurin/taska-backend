"""TAS-622. Собственный gateway/Root/PostgreSQL и test-classpath PSP, без списаний и общего стенда."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import tempfile
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from billing_owner_e2e import BillingOwnerLocal


class AutopayOptionsLocal(BillingOwnerLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'billing-service':
            props['taska.owned-fixture.autopay'] = 'true'
            props['spring.main.sources'] = 'ru.taska.billing.fixtures.OwnedAutopayConfiguration'

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name != 'billing-service':
            return
        source = self.root / 'billing-service/target/test-classes/ru/taska/billing/fixtures'
        files = sorted(source.glob('OwnedAutopay*.class'))
        e.require(any(p.name == 'OwnedAutopayConfiguration.class' for p in files), 'Test provider fixture was not compiled')
        artifact = self.dir / 'owned-autopay-fixture.jar'
        with zipfile.ZipFile(artifact, 'w') as archive:
            for path in files:
                archive.write(path, 'ru/taska/billing/fixtures/' + path.name)
        self.fixture_revision = hashlib.sha256(artifact.read_bytes()).hexdigest()
        service['volumes'].append(str(artifact) + ':/app/owned-autopay-fixture.jar:ro')
        service['entrypoint'] = ['java', '-Dloader.path=/app/owned-autopay-fixture.jar', '-cp',
                                 '/app/app.jar', 'org.springframework.boot.loader.launch.PropertiesLauncher']
        service['ports'] = ['127.0.0.1::8080']

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb in ('GetAutopayOptions', 'CreatePaymentMethodSetup', 'ConfirmPaymentMethodSetup', 'RevokePaymentMethod', 'GetSubscription'):
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb,
                      verb[0].lower() + verb[1:], ['WEB_TENANT', 'WEB_GLOBAL'],
                      ['read'] if verb.startswith('Get') else ['read', 'write'])
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantPaymentStateService/GetTenantPaymentState',
                  'getTenantPaymentState', ['SERVICE'], ['write'], 'billing')
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        self.refresh()

    def financial_state(self, tenant):
        # Только собственная локальная БД: подтверждает отсутствие скрытого двойного эффекта.
        return self.sql('billing_db', "SELECT version::text||':'||autopay_state FROM taska.subscriptions WHERE tenant_id='%s';"
                        "SELECT count(*) FROM taska.autopay_mandates;"
                        "SELECT count(*) FROM taska.outbox_events WHERE event_type='AUTOPAY_CONSENT_CHANGED';" % tenant).strip()

    def publish_options(self, owner):
        profile = json.loads(self.sql('tenant_db', "SELECT value::text FROM taska.platform_configuration_versions"
                                     " WHERE key='MERCHANT_CONFIGURATION' AND version=2;").strip())
        profile['autopay'] = {'termsVersion': 'test-v1', 'termsText': 'Тестовые условия собственного E2E. Не юридический документ.'}
        psp = dict(profile['markets'][0], method='COMMERCIAL_METHOD_PSP')
        profile['markets'].append(psp)
        profile['stripe'] = {'merchantAccount': 'owned', 'environment': 'COMMERCIAL_ENVIRONMENT_SANDBOX',
                             'apiKeyReference': 'secret://sandbox/owned/api', 'webhookKeyReference': 'secret://sandbox/owned/webhook'}
        self.sql('tenant_db', """
          INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)
          SELECT key,2,value_type,'true'::jsonb,clock_timestamp(),'%s',clock_timestamp()
          FROM taska.platform_configuration_definitions WHERE key IN ('AUTOPAY','PSP_PAYMENT');
          INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)
          VALUES('MERCHANT_CONFIGURATION',3,'JSON','%s'::jsonb,clock_timestamp(),'%s',clock_timestamp());
        """ % (owner, json.dumps(profile), owner))

    def change_terms(self, owner):
        profile = json.loads(self.sql('tenant_db', "SELECT value::text FROM taska.platform_configuration_versions"
                                     " WHERE key='MERCHANT_CONFIGURATION' AND version=3;").strip())
        profile['autopay'] = {'termsVersion': 'test-v2', 'termsText': 'Обновлённые тестовые условия E2E. Не юридический документ.'}
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)"
                 " VALUES('MERCHANT_CONFIGURATION',4,'JSON','%s'::jsonb,clock_timestamp(),'%s',clock_timestamp());" % (json.dumps(profile), owner))

    def scenarios(self):
        result = super().scenarios()
        tenant, owner, admin, scoped = self.profile_fixture
        path = '/api/v1/tenants/' + tenant + '/billing/'
        self.publish_options(self.sql('tenant_db', "SELECT owner_id FROM taska.tenants WHERE id='%s';" % tenant).strip())
        t.wait_protected_read(owner, path + 'autopay/options', 200)
        empty = self.uncached(owner.expect('GET', path + 'autopay/options', 200))
        e.require(empty['available'] is False and empty['paymentMethods'] == [], 'Initial methods must be empty')
        e.require(empty['unavailableReason'] == 'NO_ELIGIBLE_PAYMENT_METHOD', 'Missing-method reason lost')
        before = self.financial_state(tenant)
        admin.expect('GET', path + 'autopay/options', 403)
        owner.expect('GET', path.replace(tenant, str(uuid.uuid4())) + 'autopay/options', 403)
        e.require(before == self.financial_state(tenant), 'Read or denial changed financial state')
        base = path + 'payment-methods/setups'
        key = {'Idempotency-Key': str(uuid.uuid4())}
        setup = self.uncached(owner.expect('POST', base, 200, {}, key))
        replay = self.uncached(owner.expect('POST', base, 200, {}, key))
        e.require(setup == replay, 'Setup response loss created a new operation')
        confirm = base + '/' + setup['setupId'] + '/confirm'
        owner.expect('POST', confirm, 422, {})
        port = self.compose('port', 'billing-service', '8080').strip().rsplit(':', 1)[1]
        provider = e.Http('http://127.0.0.1:' + port)
        provider.expect('POST', '/owned-provider/setups/' + setup['setupId'] + '/approve', 200, {})
        method = self.uncached(owner.expect('POST', confirm, 200, {}))
        e.require(method == self.uncached(owner.expect('POST', confirm, 200, {})), 'Confirmation duplicated method')
        e.require(before == self.financial_state(tenant), 'Binding implied financial consent')
        options = self.uncached(owner.expect('GET', path + 'autopay/options', 200))
        e.require(options['available'] and options['paymentMethods'] == [method], 'Confirmed method not discoverable')
        e.require(options == self.uncached(scoped.expect('GET', path + 'autopay/options', 200)), 'Verified scoped admin read was denied')
        e.require('private-' not in json.dumps(options), 'Private PSP references escaped')
        initial_sub = self.uncached(owner.expect('GET', path + 'subscription', 200))
        self.change_terms(self.sql('tenant_db', "SELECT owner_id FROM taska.tenants WHERE id='%s';" % tenant).strip())
        stale = {'consent': True, 'confirmed': True, 'paymentMethodId': method['paymentMethodId'], 'termsVersion': options['termsVersion']}
        owner.expect('PUT', path + 'autopay', 422, stale, self.headers(initial_sub['version']))
        e.require(before == self.financial_state(tenant), 'Stale terms created a partial consent')
        options = self.uncached(owner.expect('GET', path + 'autopay/options', 200))
        e.require(options['available'] and options['paymentMethods'] == [method], 'New terms required card rebinding')
        subscription = self.uncached(owner.expect('GET', path + 'subscription', 200))
        e.require(subscription['autopayState'] == 'DISABLED', 'Unexpected consent before explicit confirmation')
        payload = {'consent': True, 'confirmed': True, 'paymentMethodId': method['paymentMethodId'], 'termsVersion': options['termsVersion']}
        key = self.headers(subscription['version'])
        receipt = self.uncached(owner.expect('PUT', path + 'autopay', 200, payload, key))
        state = self.financial_state(tenant)
        e.require(receipt == self.uncached(owner.expect('PUT', path + 'autopay', 200, payload, key)), 'Lost consent response was not replayed')
        e.require(state == self.financial_state(tenant), 'Consent replay duplicated effects')
        owner.expect('PUT', path + 'autopay', 409, dict(payload, termsVersion='different'), key)
        subscription = self.uncached(owner.expect('GET', path + 'subscription', 200))
        e.require(subscription['autopayState'] == 'CONSENTED', 'Subscription did not reflect explicit consent')
        provider.expect('POST', '/owned-provider/control', 200, {'offline': True})
        owner.expect('GET', path + 'autopay/options', 503)
        e.require(state == self.financial_state(tenant), 'Provider outage mutated consent')
        old = subscription
        owner.expect('PUT', path + 'autopay', 200, {'consent': False, 'confirmed': True}, self.headers(subscription['version']))
        subscription = self.uncached(owner.expect('GET', path + 'subscription', 200))
        e.require(subscription['autopayState'] == 'DISABLED', 'Revocation depends on working PSP')
        e.require(subscription.get('paidThrough') == old.get('paidThrough')
                  and subscription['renewalCancelled'] == old['renewalCancelled'], 'Revocation changed paid period or renewal intent')
        provider.expect('POST', '/owned-provider/control', 200, {'offline': False})
        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = [pool.submit(owner.request, 'PUT', path + 'autopay', payload, self.headers(subscription['version'])) for _ in range(2)]
            outcomes = [attempt.result() for attempt in attempts]
        e.require(sorted(reply.status for reply in outcomes) == [200, 412], 'Concurrent consent did not preserve CAS')
        subscription = self.uncached(owner.expect('GET', path + 'subscription', 200))
        e.require(subscription['autopayState'] == 'CONSENTED', 'Concurrent winner did not consent')
        owner.expect('DELETE', path + 'payment-methods/' + method['paymentMethodId'], 200)
        after_revoke = self.financial_state(tenant)
        owner.expect('DELETE', path + 'payment-methods/' + method['paymentMethodId'], 200)
        e.require(after_revoke == self.financial_state(tenant), 'Repeated method revocation changed state')
        suspended = self.uncached(owner.expect('GET', path + 'subscription', 200))
        e.require(suspended['autopayState'] == 'SUSPENDED', 'Method revocation did not invalidate its consent')
        e.require(self.sql('billing_db', "SELECT count(*) FROM taska.outbox_events WHERE event_type='AUTOPAY_INVALIDATED'"
                           " AND payload ? 'mandateId';").strip() == '1', 'Invalidation event lost mandate identity')
        owner.expect('POST', confirm, 422, {})
        unavailable = self.uncached(owner.expect('GET', path + 'autopay/options', 200))
        e.require(not unavailable['available'] and unavailable['unavailableReason'] == 'PAYMENT_METHOD_REVOKED', 'Revoked method state was lost')
        result.update({'autopayFirstConsent': 'PASS', 'autopaySetupRecovery': 'PASS', 'autopayNoDuplicateEffects': 'PASS',
                       'autopayIsolationAndRevocation': 'PASS', 'providerFixtureRevision': self.fixture_revision})
        return result


def store(root):
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-autopay-options-' + hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16])
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='autopay-options', local_cls=AutopayOptionsLocal, store_factory=store)
