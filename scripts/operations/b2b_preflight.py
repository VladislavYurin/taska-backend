"""TAS-376. Offline checks for the private B2B deployment template and observed capabilities."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / 'infra/b2b/v1/compose.json'
SERVICES = ('tenant', 'billing')
ENVIRONMENTS = ('SANDBOX', 'LIVE')
POLICIES = ('seller', 'market', 'tax', 'refund', 'documents', 'retention', 'calendar')
MOUNTS = ('tls.key', 'tls.crt', 'ca.crt', 'active.signing.json')
KID = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,62}')
DIGEST = re.compile(r'[a-z0-9./_-]+@sha256:[a-f0-9]{64}')


def require(ok):
    if not ok:
        raise ValueError('invalid configuration')


def fields(obj, names):
    require(type(obj) is dict and set(obj) == set(names.split()))


def unique(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out)
        out[key] = value
    return out


def load(path):
    with path.open('rb') as stream:
        raw = stream.read(131073)
    require(len(raw) <= 131072)
    return json.loads(raw.decode('utf-8'), object_pairs_hook=unique)


def template():
    props = {
        'taska.rpc.context.enabled': 'true', 'taska.rpc.trust.snapshot': '/run/trust/trust.json',
        'taska.rpc.trust.signing-key': '/run/identity/active.signing.json',
        'taska.rpc.tls.ca-certificate': '/run/identity/ca.crt',
        'taska.rpc.tls.certificate': '/run/identity/tls.crt', 'taska.rpc.tls.private-key': '/run/identity/tls.key',
        'taska.rpc.trust.auth-host': 'auth-service', 'taska.rpc.trust.auth-port': '9090',
        'taska.rpc.trust.tenant-host': 'tenant-service', 'taska.rpc.trust.tenant-port': '9090',
        'spring.grpc.server.ssl.enabled': 'true', 'spring.grpc.server.ssl.secure': 'true',
        'spring.grpc.server.ssl.bundle': 'rpc', 'spring.grpc.server.ssl.client-auth': 'REQUIRE',
        'spring.ssl.bundle.pem.rpc.keystore.certificate': 'file:/run/identity/tls.crt',
        'spring.ssl.bundle.pem.rpc.keystore.private-key': 'file:/run/identity/tls.key',
        'spring.ssl.bundle.pem.rpc.truststore.certificate': 'file:/run/identity/ca.crt',
        'logging.level.root': 'INFO', 'spring.codec.log-request-details': 'false'}
    obj = {'name': 'taska-b2b', 'services': {},
           'networks': {'private': {'external': True, 'name': '${TASKA_PRIVATE_NETWORK:?required}'}}}
    for domain in SERVICES:
        prefix = domain.upper()
        service = domain + '-service'
        url = 'postgresql://' + domain + '-db:5432/' + domain + '_db'
        obj['services'][service] = {
            'image': '${' + prefix + '_IMAGE:?required}',
            'read_only': True, 'tmpfs': ['/tmp'], 'networks': ['private'],
            'security_opt': ['no-new-privileges:true'], 'cap_drop': ['ALL'],
            'volumes': [
                '${' + prefix + '_IDENTITY_DIR:?required}:/run/identity:ro',
                '${' + prefix + '_SECRET_DIR:?required}:/run/secrets:ro',
                '${RPC_TRUST_DIR:?required}:/run/trust:ro'],
            'environment': {
                prefix + '_SERVER_PORT': '8080', prefix + '_GRPC_SERVER_PORT': '9090',
                prefix + '_SPRING_LIQUIBASE_URL': 'jdbc:' + url + '?sslmode=verify-full',
                prefix + '_SPRING_LIQUIBASE_USERNAME': 'taska_' + domain + '_deployer',
                prefix + '_SPRING_R2DBC_URL': 'r2dbc:' + url + '?sslMode=VERIFY_FULL',
                prefix + '_SPRING_R2DBC_USERNAME': 'taska_' + domain + '_app',
                'SPRING_CONFIG_IMPORT': 'configtree:/run/secrets/',
                'SPRING_APPLICATION_JSON': json.dumps(props, sort_keys=True, separators=(',', ':'))}}
    return obj


def keyset(data, now):
    fields(data, 'active previous lastSignedAt maxIssuedTtl stoppedAt switchedAt verifiers acknowledged revoked trusted')
    active, old = data['active'], data['previous']
    require(KID.fullmatch(active) and KID.fullmatch(old) and old != active)
    for name in ('lastSignedAt', 'maxIssuedTtl', 'stoppedAt', 'switchedAt'):
        require(type(data[name]) is int and data[name] > 0)
    require(data['lastSignedAt'] <= data['stoppedAt'] <= data['switchedAt'] <= now)
    for name in ('trusted', 'revoked', 'verifiers'):
        values = data[name]
        require(type(values) is list and all(KID.fullmatch(v) for v in values) and len(values) == len(set(values)))
    require(set(data['verifiers']) >= {'tenant-service', 'billing-service', 'auth-service', 'api-gateway'})
    acks = data['acknowledged']
    require(type(acks) is dict and set(acks) == set(data['verifiers']))
    for ack in acks.values():
        fields(ack, 'kid at')
        require(ack['kid'] == active and type(ack['at']) is int and 0 < ack['at'] <= data['switchedAt'])
    revoked = set(data['revoked'])
    require(active not in revoked)
    trusted = {active}
    if old not in revoked and now < data['lastSignedAt'] + data['maxIssuedTtl'] + 5:
        trusted.add(old)
    require(set(data['trusted']) == trusted)
    return trusted


def service_config(name, service, environment):
    fields(service, 'image identity roles secretRefs kafka privatePrefix mtls publicRpc rawLogging demoCredentials')
    require(DIGEST.fullmatch(service['image']))
    require(service['identity'] == 'spiffe://taska/' + environment.lower() + '/' + name + '-service')
    require(service['mtls'] is True and all(service[k] is False for k in ('publicRpc', 'rawLogging', 'demoCredentials')))
    require(service['privatePrefix'] == 'private/' + environment.lower() + '/' + name + '/')
    require(service['kafka'] == {'producer': [name + '.events'], 'consumer': [], 'wildcard': False})
    roles = service['roles']
    fields(roles, 'app deployer migrator')
    for role, value in roles.items():
        fields(value, 'name login bypassRls superuser canCreateRole canCreateDb replication inherit memberships')
        require(value['name'] == 'taska_' + name + '_' + role)
        require(value['login'] is (role != 'migrator'))
        require(all(value[k] is False for k in ('bypassRls', 'superuser', 'canCreateRole', 'canCreateDb', 'replication', 'inherit')))
        require(value['memberships'] == (['taska_' + name + '_migrator'] if role == 'deployer' else []))
    expected = {name.upper() + '_SPRING_R2DBC_PASSWORD', name.upper() + '_SPRING_LIQUIBASE_PASSWORD',
                'trust.json', *MOUNTS}
    expected |= ({'TENANT_PLATFORM_FLAGS_CURSOR_KEY', 'TENANT_INVITATION_SECRET', 'TENANT_MEMBERSHIP_CURSOR_KEY'}
                 if name == 'tenant' else {'BILLING_CATALOG_CURSOR_KEY'})
    refs = service['secretRefs']
    require(type(refs) is dict and set(refs) == expected)
    for key, resolved in refs.items():
        fields(resolved, 'ref resolved')
        require(resolved['ref'] == 'secret://' + environment.lower() + '/' + name + '/' + key)
        require(resolved['resolved'] is True)


def validate(document, now, environment, probe=None):
    fields(document, 'version environment observedAt services privateNetwork storagePublic policies merchant keys')
    require(type(document['version']) is int and document['version'] == 1)
    require(document['environment'] == environment and environment in ENVIRONMENTS)
    require(type(document['observedAt']) is int and 0 <= now - document['observedAt'] < 300)
    require(document['privateNetwork'] is True and document['storagePublic'] is False)
    fields(document['services'], 'tenant billing')
    for service in SERVICES:
        service_config(service, document['services'][service], environment)
    policies = document['policies']
    require(type(policies) is dict and set(policies) == set(POLICIES))
    require(all(type(version) is int and version > 0 for version in policies.values()))
    merchant = document['merchant']
    fields(merchant, 'environment callbackEnvironment callbackVerified providerReady commercialReady testKeys')
    require(merchant['environment'] == merchant['callbackEnvironment'] == environment)
    require(merchant['testKeys'] is (environment == 'SANDBOX'))
    require(merchant['callbackVerified'] is True and merchant['providerReady'] is True
            and merchant['commercialReady'] is True)
    sets = document['keys']
    fields(sets, 'rpc auth')
    trusted = {scope: keyset(item, now) for scope, item in sets.items()}
    keys = [{item['active'], item['previous'], *item['revoked']} for item in sets.values()]
    require(keys[0].isdisjoint(keys[1]))
    if probe:
        scope, kid = probe
        require(scope in trusted and kid in trusted[scope])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory', required=True, type=Path)
    parser.add_argument('--environment', choices=ENVIRONMENTS, required=True)
    parser.add_argument('--probe', nargs=2, metavar=('KEYSET', 'KID'))
    args = parser.parse_args()
    try:
        require(load(TEMPLATE) == template())
        validate(load(args.inventory), int(datetime.now(timezone.utc).timestamp()), args.environment, args.probe)
    except (ValueError, KeyError, TypeError, RecursionError, OSError):
        print('{"ready":false,"code":"CONFIGURATION_UNVERIFIED"}')
        return 1
    print('{"ready":true,"code":"PREFLIGHT_PASSED"}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
