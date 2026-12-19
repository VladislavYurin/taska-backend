"""TAS-561 native_ops tests. Need OpenSSL 3 (Ed25519) and root (chown to group 2561).

macOS LibreSSL has no Ed25519; run inside Docker from the repository root:
  docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -v "$PWD/infra/native-stage:/src:ro" -w /src \
    python:3.12-slim python3 -m unittest -v test_native_ops
"""
import base64
import contextlib
import datetime
import hashlib
import io
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import native_ops as n  # noqa: E402


def openssl3():
    try:
        return subprocess.run(['openssl', 'version'], capture_output=True, text=True).stdout.startswith('OpenSSL 3')
    except FileNotFoundError:
        return False


ROOT_USER = hasattr(os, 'geteuid') and os.geteuid() == 0
NOW = n.utcnow


@unittest.skipUnless(openssl3(), 'OpenSSL 3 CLI required (run in python:3.12-slim, see module docstring)')
class NativeOpsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.root, self.cli = base / 'root', base / 'cli'
        self.args = ['--root', str(self.root), '--cli-dir', str(self.cli), '--source', str(HERE),
                     '--environment', 'stage'] + ([] if ROOT_USER else ['--allow-non-root'])

    def tearDown(self):
        self.tmp.cleanup()

    def init(self, *extra):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = n.main(['init'] + self.args + list(extra))
        return code, out.getvalue() + err.getvalue()

    def layout(self):
        return n.Layout(self.root, n.Files(chown=ROOT_USER))

    def trust(self):
        return json.loads((self.root / 'trust/trust.json').read_text())

    def tree(self):
        skip = {'root/trust/trust.json', 'root/ops/generation', 'root/ops/state.json'}
        files = {}
        for label, base in (('root', self.root), ('cli', self.cli)):
            for p in base.rglob('*'):
                key = label + '/' + str(p.relative_to(base))
                if p.is_file() and key not in skip:
                    files[key] = (p.read_bytes(), stat.S_IMODE(os.stat(p).st_mode))
        return files

    def secrets(self):
        values = [(self.root / 'ops/ca.key').read_text()]
        for name in n.IDENTITIES:
            d = self.root / name
            values.append((d / 'tls.key').read_text())
            values.append(json.loads((d / 'active.signing.json').read_text())['privateKey'])
        for service in n.PROPERTY_SERVICES:
            props = n.parse_properties(self.root / service / 'application.properties')
            values += [v for k, v in props.items() if 'public-key' not in k and 'kid' not in k
                       and k not in ('taska.b2b.recovery.reset-url', 'taska.b2b.recovery.dispatch-enabled')]
        values.append((self.root / 'tenant-service/hsm.pin').read_text().strip())
        env = n.parse_env(self.cli / 'native.env')
        values += [v for k, v in env.items() if k.endswith('PASSWORD')]
        pieces = []
        for value in values:
            pieces.append(value)
            pieces += [line for line in value.splitlines() if len(line) > 20 and 'PRIVATE KEY' not in line]
        return [p for p in pieces if len(p) >= 16]

    # ------------------------------------------------------------ init

    def test_init_creates_every_identity_with_modes_and_group(self):
        code, _ = self.init()
        self.assertEqual(0, code)
        mode = lambda p: stat.S_IMODE(os.stat(p).st_mode)  # noqa: E731
        self.assertEqual(0o700, mode(self.root / 'ops'))
        self.assertEqual(0o600, mode(self.root / 'ops/ca.key'))
        self.assertEqual(0o444, mode(self.root / 'trust/trust.json'))
        self.assertEqual(0o600, mode(self.cli / 'native.env'))
        self.assertEqual(0o600, mode(self.root / 'ops/native.env'))
        self.assertEqual(0o2770, mode(self.root / 'tenant-hsm/tokens'))
        for name in n.IDENTITIES:
            d = self.root / name
            self.assertEqual(0o750, mode(d), name)
            wanted = {'ca.crt', 'tls.crt', 'tls.key', 'active.signing.json'}
            if name in n.PROPERTY_SERVICES:
                wanted.add('application.properties')
            if name == 'tenant-service':
                wanted |= {'hsm.pin', 'java.security', 'free-purpose.properties'}
            self.assertEqual(wanted, {p.name for p in d.iterdir()}, name)
            for p in d.iterdir():
                self.assertEqual(0o640, mode(p), str(p))
                if ROOT_USER:
                    self.assertEqual((0, n.GID), (os.stat(p).st_uid, os.stat(p).st_gid), str(p))
        for p in [self.root / 'tenant-hsm', self.root / 'tenant-hsm/softhsm2.conf', self.root / 'tenant-hsm/tokens']:
            if ROOT_USER:
                self.assertEqual(n.GID, os.stat(p).st_gid, str(p))
        self.assertEqual({'native.compose.yml', 'native.env', 'initdb'}, {p.name for p in self.cli.iterdir()})
        self.assertEqual((HERE / 'initdb/issue.sql').read_bytes(), (self.cli / 'initdb/issue.sql').read_bytes())

    def test_second_init_keeps_every_key_and_secret(self):
        self.init()
        before = self.tree()
        first_trust = self.trust()
        code, output = self.init()
        self.assertEqual(0, code)
        self.assertEqual(before, self.tree())
        self.assertIn('nothing to change', output)
        self.assertGreater(self.trust()['generation'], first_trust['generation'])
        self.assertEqual(first_trust['services'], self.trust()['services'])
        self.assertEqual(first_trust['keys'], self.trust()['keys'])

    def test_init_fills_only_what_is_missing(self):
        self.init()
        path = self.root / 'auth-service/application.properties'
        props = n.parse_properties(path)
        dropped = 'taska.b2b.recovery.keys'
        kept = {k: v for k, v in props.items() if k != dropped}
        path.write_text(''.join(k + '=' + v + '\n' for k, v in kept.items()) + 'operator.extra=1\n')
        env = n.parse_env(self.cli / 'native.env')
        env['TASKA_NATIVE_DELIVERY_TENANTS'] = '11111111-2222-4333-8444-555555555555'
        (self.cli / 'native.env').write_text(''.join(k + '=' + v + '\n' for k, v in env.items()))
        self.init()
        after = n.parse_properties(path)
        for key, value in kept.items():
            self.assertEqual(value, after[key], key)
        self.assertEqual('1', after['operator.extra'])
        self.assertRegex(after[dropped], r'^rc1:[A-Za-z0-9+/]{43}=$')
        self.assertEqual(env, n.parse_env(self.cli / 'native.env'))
        (self.cli / 'native.env').unlink()
        self.init()
        self.assertEqual(env, n.parse_env(self.cli / 'native.env'), 'restored from the host-only copy')

    def test_properties_have_the_formats_the_services_parse(self):
        self.init()
        auth = n.parse_properties(self.root / 'auth-service/application.properties')
        private = base64.b64decode(auth['taska.b2b.sessions.ed25519-private-key'])
        self.assertEqual(auth['taska.b2b.sessions.ed25519-public-key'], base64.b64encode(n.ed25519_public(private)).decode())
        self.assertTrue(auth['taska.b2b.sessions.ed25519-kid'].strip())
        self.assertEqual(32, len(base64.b64decode(auth['taska.b2b.sessions.refresh-receipt-key'])))
        for ring in ('account-security', 'recovery'):
            key_id, key = auth['taska.b2b.' + ring + '.keys'].split(':', 1)
            self.assertRegex(key_id, r'^[A-Za-z0-9_-]{1,32}$')
            self.assertEqual(32, len(base64.b64decode(key)))
            self.assertEqual(key_id, auth['taska.b2b.' + ring + '.active-key'])
        self.assertNotEqual(auth['taska.b2b.account-security.keys'].split(':')[1], auth['taska.b2b.recovery.keys'].split(':')[1])
        self.assertEqual('https://taska.ozero.dev/reset-password', auth['taska.b2b.recovery.reset-url'])
        self.assertEqual('true', auth['taska.b2b.recovery.dispatch-enabled'])
        tenant = n.parse_properties(self.root / 'tenant-service/application.properties')
        for key in ('taska.tenant.membership-cursor-key', 'taska.tenant.platform-flags-cursor-key',
                    'taska.tenant.invitation-secret'):
            self.assertEqual(32, len(base64.b64decode(tenant[key])), key)
        billing = n.parse_properties(self.root / 'billing-service/application.properties')
        self.assertEqual(32, len(base64.b64decode(billing['BILLING_CATALOG_CURSOR_KEY'])))
        for service in ('api-gateway', 'project-service', 'admin-service'):
            self.assertEqual({}, n.parse_properties(self.root / service / 'application.properties'))

    def test_free_files_match_the_tenant_rules(self):
        self.init()
        t = self.root / 'tenant-service'
        pin = (t / 'hsm.pin').read_bytes()
        self.assertTrue(pin.endswith(b'\n') and 0 < len(pin) - 1 <= 255 and all(32 <= c <= 126 for c in pin[:-1]))
        self.assertEqual('security.provider.13=SunPKCS11 /run/hsm/taskafree.cfg\n', (t / 'java.security').read_text())
        self.assertIsNone(n.free_purpose_problems(t / 'free-purpose.properties', n.utcnow()))
        values = dict(line.split('=', 1) for line in (t / 'free-purpose.properties').read_text().splitlines())
        self.assertEqual('FREE_ELIGIBILITY', values['purpose'])
        self.assertRegex(values['version'], r'^STAGE-TEST-\d{8}$')
        days = (n.parse_instant(values['validUntil']) - n.parse_instant(values['approvedAt'])).days
        self.assertEqual(180, days)
        self.assertIn('directories.tokendir = /run/hsm/tokens', (self.root / 'tenant-hsm/softhsm2.conf').read_text())
        cfg = (self.root / 'tenant-hsm/taskafree.cfg').read_text()
        self.assertIn('library = /run/hsm/lib/libsofthsm2.so', cfg)
        self.assertIn('CKA_EXTRACTABLE = false', cfg)

    def test_existing_token_without_pin_stops_init_and_is_untouched(self):
        self.init()
        token = self.root / 'tenant-hsm/tokens/0d1e/token.object'
        token.parent.mkdir()
        token.write_bytes(b'token')
        (self.root / 'tenant-service/hsm.pin').unlink()
        code, output = self.init()
        self.assertEqual(2, code)
        self.assertIn('never be re-created', output)
        self.assertEqual(b'token', token.read_bytes())
        self.assertFalse((self.root / 'tenant-service/hsm.pin').exists())

    def test_native_env_holds_settings_and_generated_db_passwords(self):
        self.init()
        env = n.parse_env(self.cli / 'native.env')
        self.assertEqual(str(self.root), env['TASKA_NATIVE_ROOT'])
        self.assertEqual('stage', env['DEPLOY_ENVIRONMENT'])
        self.assertEqual('https://taska.ozero.dev/join', env['TASKA_NATIVE_JOIN_URL'])
        self.assertEqual('https://taska.ozero.dev/connect', env['OAUTH_APPLICATION_CONNECT_URI'])
        self.assertEqual(('1', '1'), (env['TASKA_FREE_ACTIVE_VERSION'], env['TASKA_FREE_MATCHING_VERSIONS']))
        self.assertEqual(n.TENANT_IMAGE, env['TASKA_TENANT_IMAGE'])
        self.assertRegex(env['TASKA_NATIVE_DELIVERY_TENANTS'],
                         r'^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$')
        passwords = [env[k] for k in n.db_password_names()]
        self.assertEqual(14, len(passwords))  # operator for tenant and billing, app and deploy for six
        self.assertEqual(14, len(set(passwords)))
        for value in passwords:
            self.assertRegex(value, r'^[0-9a-f]{48}$')
        compose = (HERE / 'native.compose.yml').read_text()
        for variable in set(re.findall(r'\$\{([A-Z0-9_]+):\?', compose)):
            if variable in ('POSTGRES_USER', 'POSTGRES_PASSWORD') or re.fullmatch(
                r'(?:AUTH|PROJECT|ISSUE|WORKFLOW|NOTIFICATION|ADMIN)_DB_NAME|'
                r'ADMIN_RO_(?:AUTH|PROJECT|ISSUE|WORKFLOW|NOTIFICATION|ADMIN)_R2DBC_(?:USERNAME|PASSWORD)',
                variable
            ):
                self.assertNotIn(variable, set(env))  # only from the backend .env
            else:
                self.assertIn(variable, set(env))

    # ------------------------------------------------------------ certificates

    def test_leaf_certificates_follow_the_san_rules(self):
        self.init()
        ca = self.root / 'ops/ca.crt'
        ca_days = (n.certificate_not_after(ca) - n.utcnow()).days
        self.assertIn(ca_days, range(3 * 365 - 2, 3 * 365 + 1))
        for name in n.IDENTITIES:
            d = self.root / name
            self.assertEqual([], n.certificate_problems(d, ca, 'stage', name), name)
            uris, dns = n.san_entries(d / 'tls.crt')
            self.assertEqual(['spiffe://taska/stage/' + name], uris)
            self.assertEqual({name, 'localhost'}, set(dns))
            text = n.certificate_text(d / 'tls.crt')
            self.assertIn('TLS Web Server Authentication, TLS Web Client Authentication', text)
            self.assertIn('Public-Key: (2048 bit)', text)
            self.assertIn('CA:FALSE', text)
            self.assertIn((n.certificate_not_after(d / 'tls.crt') - n.utcnow()).days, (363, 364, 365))
            self.assertTrue((d / 'tls.key').read_text().startswith('-----BEGIN PRIVATE KEY-----'))
            self.assertEqual(ca.read_bytes(), (d / 'ca.crt').read_bytes())

    def test_broken_leaf_is_reissued_and_trust_follows(self):
        self.init()
        d = self.root / 'issue-service'
        old = n.fingerprint(d / 'tls.crt')
        (d / 'tls.key').write_bytes(n.openssl('genpkey', '-algorithm', 'RSA', '-pkeyopt', 'rsa_keygen_bits:2048'))
        _, output = self.init()
        self.assertIn('issue-service: leaf certificate issued (key does not match certificate)', output)
        self.assertEqual([n.fingerprint(d / 'tls.crt')], self.trust()['services']['issue-service']['certificates'])
        self.assertNotEqual(old, n.fingerprint(d / 'tls.crt'))

    # ------------------------------------------------------------ trust snapshot

    def test_trust_snapshot_satisfies_managed_rpc_trust_rules(self):
        self.init()
        s = self.trust()
        now = n.utcnow()
        for reader in n.IDENTITIES:
            n.validate_snapshot(s, now, reader)
        self.assertEqual(1, s['version'])
        self.assertEqual('stage', s['environment'])
        ttl = (n.parse_instant(s['validUntil']) - n.parse_instant(s['issuedAt'])).total_seconds()
        self.assertLessEqual(ttl, 120)
        self.assertEqual(110, ttl)
        self.assertEqual(set(n.IDENTITIES), set(s['services']))
        self.assertTrue(n.edge_identities(s['edges']) <= set(s['services']))
        for e in s['edges']:
            if 'SERVICE' in e['kinds']:
                self.assertIn(e['purpose'], n.PURPOSES)
                self.assertTrue(e['serviceIdentities'] and set(e['serviceIdentities']) <= set(s['services']))
            else:
                self.assertEqual(('USER', []), (e['purpose'], e['serviceIdentities']))
        for name in n.IDENTITIES:
            entry = s['services'][name]
            self.assertEqual('1', entry['generation'])
            self.assertEqual([n.fingerprint(self.root / name / 'tls.crt')], entry['certificates'])
            material = json.loads((self.root / name / 'active.signing.json').read_text())
            key = [k for k in s['keys'] if k['issuer'] == name]
            self.assertEqual(1, len(key))
            self.assertEqual(material['kid'], key[0]['kid'])
            public = n.ed25519_public(base64.b64decode(material['privateKey']))
            self.assertEqual(base64.b64encode(public).decode(), key[0]['publicKey'])
            self.assertEqual(44, len(public))
            self.assertFalse(key[0]['revoked'])
            window = n.parse_instant(key[0]['notAfter']) - n.utcnow()
            self.assertIn(window.days, (364, 365))
        self.assertLess(len(n.canonical(s)), 1_048_576)

    def test_generation_is_monotonic_across_restarts_and_clock_steps(self):
        self.init()
        first = self.trust()['generation']
        second = n.refresh_once(self.layout(), clock_ms=1)['generation']
        self.assertEqual(first + 1, second)
        (self.root / 'ops/generation').unlink()
        third = n.refresh_once(n.Layout(self.root, n.Files(chown=ROOT_USER)), clock_ms=5)['generation']
        self.assertEqual(second + 1, third, 'trust.json is the floor when the counter file is lost')
        later = n.refresh_once(self.layout(), clock_ms=third + 10_000)['generation']
        self.assertEqual(third + 10_000, later, 'epoch-ms wins when it is ahead')
        self.assertEqual(str(later), (self.root / 'ops/generation').read_text().strip())

    def test_publishers_serialize_on_the_same_lock(self):
        self.init()
        old = self.trust()['generation']
        commands = [['refresh', '--once'], ['rotate', '--identity', 'issue-service'],
                    ['rotate', '--identity', 'project-service']]
        with (self.root / 'ops/publish.lock').open('a') as lock:
            n.fcntl.flock(lock, n.fcntl.LOCK_EX)
            jobs = [subprocess.Popen([sys.executable, str(HERE / 'native_ops.py')] + command
                                     + ['--root', str(self.root)] + ([] if ROOT_USER else ['--allow-non-root']),
                                     stdout=subprocess.DEVNULL) for command in commands]
            for job in jobs:
                with self.assertRaises(subprocess.TimeoutExpired):
                    job.wait(timeout=0.2)
            self.assertEqual(old, self.trust()['generation'])
        for job in jobs:
            self.assertEqual(0, job.wait(timeout=20))
        final = self.trust()
        self.assertGreaterEqual(final['generation'], old + len(jobs))
        for service in n.IDENTITIES:
            kid = json.loads((self.root / service / 'active.signing.json').read_text())['kid']
            self.assertIn(kid, {k['kid'] for k in final['keys'] if k['issuer'] == service})

    def test_validator_rejects_what_the_java_side_rejects(self):
        self.init()
        now = n.utcnow()
        good = self.trust()

        def broken(change):
            s = json.loads(json.dumps(good))
            change(s)
            return s

        cases = {
            'ttl over 120 s': lambda s: s.update(validUntil=n.instant(now + datetime.timedelta(seconds=121)),
                                                 issuedAt=n.instant(now)),
            'expired': lambda s: s.update(validUntil=n.instant(now - datetime.timedelta(seconds=1)),
                                          issuedAt=n.instant(now - datetime.timedelta(seconds=60))),
            'issued in the future': lambda s: s.update(issuedAt=n.instant(now + datetime.timedelta(seconds=30)),
                                                       validUntil=n.instant(now + datetime.timedelta(seconds=60))),
            'version': lambda s: s.update(version=2),
            'service generation not a string': lambda s: s['services']['auth-service'].update(generation=1),
            'bad fingerprint': lambda s: s['services']['auth-service'].update(certificates=['ABC']),
            'edge identity unknown': lambda s: s['edges'][0].update(audience='classic-avatar-reader'),
            'service edge purpose': lambda s: [e.update(purpose='USER') for e in s['edges'] if 'SERVICE' in e['kinds']][:1],
            'service edge identity': lambda s: [e.update(serviceIdentities=['nobody']) for e in s['edges']
                                                if 'SERVICE' in e['kinds']][:1],
            'user edge purpose': lambda s: [e.update(purpose='billing') for e in s['edges']
                                            if 'SERVICE' not in e['kinds']][:1],
            'wildcard rpc': lambda s: s['edges'][0].update(rpc='ru.taska.*'),
            'SET without tenants': lambda s: s['edges'][0].update(tenantMode='SET'),
            'duplicate key': lambda s: s['keys'].append(dict(s['keys'][0])),
            'extra field': lambda s: s.update(signature='x'),
        }
        for reason, change in cases.items():
            with self.subTest(reason):
                with self.assertRaises(ValueError):
                    n.validate_snapshot(broken(change), now, 'auth-service')
        with self.assertRaises(ValueError):
            n.validate_snapshot(broken(lambda s: s['services'].pop('mcp-server')), now, 'mcp-server')

    def test_refresh_never_publishes_an_invalid_snapshot(self):
        self.init()
        before = (self.root / 'trust/trust.json').read_bytes()
        state = json.loads((self.root / 'ops/state.json').read_text())
        state['edges'].append(dict(state['edges'][0], audience='nobody'))
        (self.root / 'ops/state.json').write_text(json.dumps(state))
        with self.assertRaises(ValueError):
            n.refresh_once(self.layout())
        self.assertEqual(before, (self.root / 'trust/trust.json').read_bytes())

    def test_refresh_loop_logs_errors_and_keeps_going(self):
        calls, sleeps = [], []

        def flaky(layout, ttl):
            calls.append(ttl)
            if len(calls) == 1:
                raise OSError('disk hiccup')
            return {'generation': len(calls), 'services': {}, 'edges': []}

        def sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) >= 3:
                raise KeyboardInterrupt

        out = io.StringIO()
        with mock.patch.object(n, 'refresh_once', flaky), mock.patch.object(n.time, 'sleep', sleep), \
                contextlib.redirect_stdout(out):
            with self.assertRaises(KeyboardInterrupt):
                n.refresh_loop(self.layout(), 20, 110)
        self.assertEqual([5, 20, 20], sleeps)
        self.assertIn('trust refresh failed (1 in a row): OSError', out.getvalue())
        self.assertNotIn('disk hiccup', out.getvalue())

    def test_rotate_keeps_the_old_material_trusted_for_the_grace_period(self):
        self.init()
        d = self.root / 'billing-service'
        old_print, old_kid = n.fingerprint(d / 'tls.crt'), json.loads((d / 'active.signing.json').read_text())['kid']
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, n.main(['rotate', '--root', str(self.root), '--identity', 'billing-service',
                                        '--grace-hours', '2'] + ([] if ROOT_USER else ['--allow-non-root'])))
        s = self.trust()
        new_print, new_kid = n.fingerprint(d / 'tls.crt'), json.loads((d / 'active.signing.json').read_text())['kid']
        self.assertEqual({old_print, new_print}, set(s['services']['billing-service']['certificates']))
        keys = {k['kid']: k for k in s['keys'] if k['issuer'] == 'billing-service'}
        self.assertEqual({old_kid, new_kid}, set(keys))
        grace = n.parse_instant(keys[old_kid]['notAfter']) - n.utcnow()
        self.assertLessEqual(grace, datetime.timedelta(hours=2))
        for reader in n.IDENTITIES:
            n.validate_snapshot(s, n.utcnow(), reader)
        later = n.build_snapshot(json.loads((self.root / 'ops/state.json').read_text()),
                                 n.utcnow() + datetime.timedelta(hours=3), 1, 110)
        self.assertEqual([new_print], later['services']['billing-service']['certificates'])

    def test_check_passes_on_fresh_material_except_the_softhsm_steps(self):
        self.init()
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = n.main(['check', '--root', str(self.root), '--cli-dir', str(self.cli), '--environment', 'stage'])
        failures = [line for line in out.getvalue().splitlines() if line.startswith('FAIL')]
        expected = ['FAIL tenant-hsm library (hsm.sh)', 'FAIL tenant-hsm token (hsm.sh)',
                    'FAIL tenant-hsm verified HMAC receipt']
        if not ROOT_USER:
            failures = [f for f in failures if 'owner/mode' not in f]
        self.assertEqual(expected, failures)
        self.assertEqual(1, code)

    # ------------------------------------------------------------ secrets never printed

    def test_no_secret_reaches_stdout_or_stderr(self):
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
        runs = [[sys.executable, str(HERE / 'native_ops.py'), 'init'] + self.args]
        runs.append(runs[0])
        runs.append([sys.executable, str(HERE / 'native_ops.py'), 'refresh', '--once', '--root', str(self.root)]
                    + ([] if ROOT_USER else ['--allow-non-root']))
        runs.append([sys.executable, str(HERE / 'native_ops.py'), 'check', '--root', str(self.root),
                     '--cli-dir', str(self.cli)])
        output = ''
        for argv in runs:
            done = subprocess.run(argv, capture_output=True, text=True, env=env)
            output += done.stdout + done.stderr
        self.assertIn('init: trust.json generation', output)
        for secret in self.secrets():
            self.assertNotIn(secret, output)

    # ------------------------------------------------------------ repository files

    def test_empty_library_and_placeholder_token_cannot_pass_hsm_check(self):
        self.init()
        layout = self.layout()
        (layout.hsm / 'lib/libsofthsm2.so').touch()
        (layout.hsm / 'tokens/placeholder').touch()
        self.assertFalse(n.verified_hsm(layout))
        objects = layout.hsm / 'tokens/token'
        objects.mkdir()
        (objects / 'key.object').write_bytes(b'changed')
        (layout.hsm / 'lib/libsofthsm2.so').write_bytes(b'changed')
        proof = layout.ops / 'free'
        proof.mkdir()
        (proof / 'v1.hmac').write_text('0' * 64)
        (proof / 'verified').write_text('stale')
        self.assertFalse(n.verified_hsm(layout))

    def test_check_compares_every_installed_overlay_file(self):
        self.init()
        for index, name in enumerate(n.CLI_FILES):
            path = self.cli / name
            self.assertEqual((HERE / name).read_bytes(), path.read_bytes())
            if index % 3 == 0:
                path.unlink()
            else:
                path.write_bytes(b'' if index % 3 == 1 else b'corrupt')
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(1, n.main(['check', '--root', str(self.root), '--cli-dir', str(self.cli)]))
        for name in n.CLI_FILES:
            self.assertIn('FAIL ' + name + ' installed', out.getvalue())

    def test_manifest_lists_current_hashes(self):
        lines = (HERE / 'MANIFEST.sha256').read_text().splitlines()
        self.assertEqual(list(n.MANIFEST_FILES), [line.split('  ', 1)[1] for line in lines])
        for line in lines:
            digest, name = line.split('  ', 1)
            self.assertEqual(hashlib.sha256((HERE / name).read_bytes()).hexdigest(), digest, name)

    def test_edges_file_is_the_union_plus_the_proven_additions(self):
        edges = json.loads((HERE / 'edges.json').read_text())
        self.assertEqual(674, len(edges))
        self.assertEqual(len(edges), len({n.canonical(e) for e in edges}))
        for e in edges:
            self.assertEqual(set(n.EDGE_FIELDS), set(e))
            self.assertEqual(e, n.clean_edge(e))
        self.assertTrue(n.edge_identities(edges) <= set(n.IDENTITIES))
        added = [n.clean_edge(e) for e in json.loads((HERE / 'edges-added.json').read_text())]
        for edge in added:
            self.assertIn(edge, edges)
        self.assertEqual({('tenant-service', 'FREE_ELIGIBILITY'), ('tenant-service', 'FREE_MINIMIZATION')},
                         {(e['issuer'], e['purpose']) for e in edges if e['rpc'].endswith('/ReadFreeIdentity')})

    def test_list_connected_apps_has_separate_web_session_rules(self):
        rpc = 'ru.taska.oauth.v1.ConnectedAppsService/ListConnectedApps'
        rules = [edge for edge in n.load_edges(HERE / 'edges.json') if edge['rpc'] == rpc]
        common = dict(
            rpc=rpc, action='listConnectedApps', issuer='api-gateway', audience='auth-service',
            purpose='USER', serviceIdentities=[], tenants=[],
        )
        self.assertCountEqual([
            dict(common, kinds=['WEB_GLOBAL'], scopes=['account:read', 'account:write'], tenantMode='NONE'),
            dict(common, kinds=['WEB_TENANT'], scopes=['read', 'write'], tenantMode='BOUND'),
        ], rules)

    def test_revocation_without_tenant_has_separate_web_session_rules(self):
        rpc = 'ru.taska.oauth.v1.ConnectedAppsService/RevokeConnectedAppWithoutTenant'
        rules = [edge for edge in n.load_edges(HERE / 'edges.json') if edge['rpc'] == rpc]
        common = dict(
            rpc=rpc, action='revokeConnectedAppWithoutTenant', issuer='api-gateway',
            audience='auth-service', purpose='USER', serviceIdentities=[], tenants=[],
        )
        self.assertCountEqual([
            dict(common, kinds=['WEB_GLOBAL'], scopes=['account:read', 'account:write'], tenantMode='NONE'),
            dict(common, kinds=['WEB_TENANT'], scopes=['read', 'write'], tenantMode='BOUND'),
        ], rules)

    def test_compose_adds_group_to_every_container_identity(self):
        text = (HERE / 'native.compose.yml').read_text()
        services = re.findall(r'^  ([a-z][a-z0-9-]+):\n((?:    .*\n|\n)*)', text, re.M)
        grouped = {name for name, body in services if "group_add: ['%d']" % n.GID in body}
        self.assertEqual(set(n.IDENTITIES) - {'taska-operator'}, grouped)
        self.assertIn('TASKA_RPC_TRUST_SNAPSHOT: /run/taska-trust/trust.json', text)
        self.assertIn('target: /run/hsm', text)

    def test_ops_fetcher_verifies_every_file_before_running_init(self):
        text = (HERE / 'ops.compose.yml').read_text()
        block = text.split('    command:\n      - |\n', 1)[1].split('\n\n', 1)[0]
        code = textwrap.dedent(block)
        manifest = (HERE / 'MANIFEST.sha256').read_bytes()
        ref = 'a' * 40
        with tempfile.TemporaryDirectory() as tmp:
            code = code.replace('/srv/taska-native', tmp)

            def urlopen(url, timeout):
                prefix = 'https://raw.githubusercontent.com/VladislavYurin/taska-backend/' + ref + '/infra/native-stage/'
                self.assertTrue(url.startswith(prefix), url)
                data = (HERE / url[len(prefix):]).read_bytes()
                return _Response(data)

            env = {'NATIVE_OPS_REPO': 'VladislavYurin/taska-backend', 'NATIVE_OPS_REF': ref,
                   'NATIVE_OPS_MANIFEST_SHA256': hashlib.sha256(manifest).hexdigest()}
            calls = []
            with mock.patch.dict(os.environ, env), mock.patch('urllib.request.urlopen', urlopen), \
                    mock.patch('os.execv', lambda *a: calls.append(a)), contextlib.redirect_stdout(io.StringIO()):
                exec(compile(code, 'ops-fetcher', 'exec'), {'__name__': '__main__'})
            installed = Path(tmp) / 'ops/bin'
            for name in n.MANIFEST_FILES:
                self.assertEqual((HERE / name).read_bytes(), (installed / name).read_bytes(), name)
            self.assertEqual(ref + '\n', (installed / 'REF').read_text())
            self.assertEqual(['init', '--root', tmp, '--cli-dir', '/etc/dokploy/taska-native',
                              '--source', str(installed)], calls[0][1][3:])
            env['NATIVE_OPS_MANIFEST_SHA256'] = '0' * 64
            with mock.patch.dict(os.environ, env), mock.patch('urllib.request.urlopen', urlopen), \
                    mock.patch('os.execv', lambda *a: calls.append(a)):
                with self.assertRaises(SystemExit):
                    exec(compile(code, 'ops-fetcher', 'exec'), {'__name__': '__main__'})
            self.assertEqual(1, len(calls))


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


if __name__ == '__main__':
    unittest.main()
