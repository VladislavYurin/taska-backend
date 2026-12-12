"""TAS-376. Disposable metadata, no keys or credentials."""
import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location('preflight',
    Path(__file__).resolve().parents[1] / 'operations/b2b_preflight.py')
cfg = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cfg)
NOW = 2_000_000_000


def keys(scope):
    verifiers = ['auth-service', 'api-gateway', 'tenant-service', 'billing-service']
    active = scope + '-next'
    previous = scope + '-old'
    return dict(active=active, previous=previous, lastSignedAt=NOW - 60, maxIssuedTtl=60,
                stoppedAt=NOW - 60, switchedAt=NOW - 60, verifiers=verifiers,
                acknowledged={v: {'kid': active, 'at': NOW - 65} for v in verifiers},
                revoked=[], trusted=[active, previous])


def fixture(environment='SANDBOX'):
    namespace = environment.lower()
    services = {}
    for domain in cfg.SERVICES:
        secret_names = (['TENANT_PLATFORM_FLAGS_CURSOR_KEY', 'TENANT_INVITATION_SECRET',
                         'TENANT_MEMBERSHIP_CURSOR_KEY'] if domain == 'tenant' else ['BILLING_CATALOG_CURSOR_KEY'])
        secret_names += [domain.upper() + '_SPRING_R2DBC_PASSWORD', domain.upper() + '_SPRING_LIQUIBASE_PASSWORD',
                         'trust.json', *cfg.MOUNTS]
        refs = {name: dict(ref='secret://' + namespace + '/' + domain + '/' + name, resolved=True) for name in secret_names}
        roles = {role: dict(name='taska_' + domain + '_' + role, login=role != 'migrator', bypassRls=False,
                           superuser=False, canCreateRole=False, canCreateDb=False, replication=False, inherit=False,
                           memberships=['taska_' + domain + '_migrator'] if role == 'deployer' else [])
                 for role in ('app', 'deployer', 'migrator')}
        services[domain] = dict(image='owned/' + domain + '@sha256:' + 'a' * 64, roles=roles,
                                identity='spiffe://taska/' + namespace + '/' + domain + '-service',
                                secretRefs=refs, kafka=dict(producer=[domain + '.events'], consumer=[], wildcard=False),
                                privatePrefix='private/' + namespace + '/' + domain + '/', mtls=True,
                                publicRpc=False, rawLogging=False, demoCredentials=False)
    return dict(version=1, environment=environment, observedAt=NOW, services=services, privateNetwork=True,
                storagePublic=False, policies=dict.fromkeys(cfg.POLICIES, 1),
                merchant=dict(environment=environment, callbackEnvironment=environment, callbackVerified=True,
                              providerReady=True, commercialReady=True, testKeys=environment == 'SANDBOX'),
                keys={'rpc': keys('rpc'), 'auth': keys('auth')})


class DeploymentCheck(unittest.TestCase):
    def assert_rejected(self, document, at=NOW, probe=None):
        with self.assertRaises((ValueError, KeyError, TypeError)):
            cfg.validate(document, at, 'SANDBOX', probe)

    def test_isolated_compose_uses_the_service_templates_and_private_rpc(self):
        self.assertEqual(cfg.load(cfg.TEMPLATE), cfg.template())
        for domain in cfg.SERVICES:
            module = cfg.ROOT / 'infra' / domain
            bootstrap = (module / 'bootstrap.psql').read_text()
            path = next(s[4:] for s in bootstrap.splitlines() if s.startswith('\\ir '))
            self.assertTrue((module / path).is_file())
            self.assertIn('resources/db/tenant:/opt/taska/templates:ro', (module / 'compose.yml').read_text())
            service = cfg.template()['services'][domain + '-service']
            self.assertNotIn('ports', service)
            self.assertNotIn('privileged', service)
            config = json.loads(service['environment']['SPRING_APPLICATION_JSON'])
            self.assertEqual('REQUIRE', config['spring.grpc.server.ssl.client-auth'])
            self.assertEqual('true', config['taska.rpc.context.enabled'])

    def test_roles_secrets_storage_and_ingress_are_checked_per_service(self):
        cfg.validate(fixture(), NOW, 'SANDBOX')
        for domain in cfg.SERVICES:
            for field in ('superuser', 'bypassRls', 'inherit', 'canCreateDb', 'replication', 'canCreateRole'):
                d = fixture()
                d['services'][domain]['roles']['app'][field] = True
                self.assert_rejected(d)
            for field in ('rawLogging', 'publicRpc', 'demoCredentials', 'mtls'):
                d = fixture()
                d['services'][domain][field] = field != 'mtls'
                self.assert_rejected(d)
            d = fixture()
            d['services'][domain]['secretRefs']['tls.key']['resolved'] = False
            self.assert_rejected(d)
            d = fixture()
            d['services'][domain]['kafka']['wildcard'] = True
            self.assert_rejected(d)

    def test_missing_policy_or_live_mixup_fails(self):
        for name in cfg.POLICIES:
            d = fixture()
            del d['policies'][name]
            self.assert_rejected(d)
        d = fixture()
        d['merchant']['callbackEnvironment'] = 'LIVE'
        self.assert_rejected(d)
        self.assert_rejected(fixture(), NOW + 301)
        d = fixture()
        d['storagePublic'] = True
        self.assert_rejected(d)

    def test_live_requires_verified_live_callback_and_explicit_non_test_keys(self):
        cfg.validate(fixture('LIVE'), NOW, 'LIVE')
        for field, wrong in [('testKeys', True), ('testKeys', 0), ('callbackVerified', False),
                             ('callbackEnvironment', 'SANDBOX'), ('environment', 'SANDBOX')]:
            with self.subTest(field=field, wrong=wrong), self.assertRaises(ValueError):
                document = fixture('LIVE')
                document['merchant'][field] = wrong
                cfg.validate(document, NOW, 'LIVE')

    def test_only_confirmed_signers_and_verifiers_may_switch(self):
        for field, value in (('stoppedAt', NOW), ('switchedAt', NOW - 70), ('active', 'auth-next')):
            d = fixture()
            d['keys']['rpc'][field] = value
            self.assert_rejected(d)
        d = fixture()
        d['keys']['rpc']['acknowledged']['tenant-service']['kid'] = 'rpc-old'
        self.assert_rejected(d)
        d = fixture()
        del d['keys']['rpc']['acknowledged']['billing-service']
        self.assert_rejected(d)

    def test_old_verifier_expires_at_exact_ttl_plus_skew_and_revocation_is_immediate(self):
        for scope in ('rpc', 'auth'):
            old, active = scope + '-old', scope + '-next'
            d = fixture()
            cfg.validate(d, NOW, 'SANDBOX', (scope, active))
            cfg.validate(d, NOW + 4, 'SANDBOX', (scope, old))
            self.assert_rejected(d, NOW + 5)
            self.assert_rejected(d, probe=(scope, 'unknown'))
            d['keys'][scope]['revoked'] = [old]
            self.assert_rejected(d)
            d['keys'][scope]['trusted'] = [active]
            cfg.validate(d, NOW, 'SANDBOX', (scope, active))
            self.assert_rejected(d, probe=(scope, old))
            for item in d['keys'].values():
                item['trusted'] = [item['active']]
            cfg.validate(d, NOW + 5, 'SANDBOX', (scope, active))
            self.assert_rejected(d, NOW + 5, (scope, old))
