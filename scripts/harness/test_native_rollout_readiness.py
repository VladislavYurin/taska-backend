"""Controlled local evidence only. No access to a shared system or its keys."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

import native_rollout_readiness as checker


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc).replace(microsecond=0)
        self.origin = 'https://ui.fixture.internal'
        self.bundle = {
            'schema': 'TASKA_NATIVE_1', 'phase': 'prepare', 'target': 'taska-shared',
            'backend': 'ad' * 20, 'frontend': 'bc' * 20,
            'overlay': hashlib.sha256(checker.OVERLAY.read_bytes()).hexdigest(),
            'connect': self.origin + '/connect', 'windowStart': self.when(-45),
            'windowEnd': self.when(5), 'oauthCopySeconds': 240,
            'freeActive': 3, 'freeMatching': [1, 2, 3], 'freePersisted': [1, 2],
            'freeApprovedAt': self.when(-3600), 'freeValidUntil': self.when(3600),
            'receipts': {k: self.receipt(-60) for k in checker.REQUIRED}}

    def when(self, minutes):
        return (self.now + timedelta(minutes=minutes)).strftime('%Y-%m-%dT%H:%M:%SZ')

    def receipt(self, minutes):
        return {'id': str(uuid.uuid4()), 'checkedAt': self.when(minutes),
                'validUntil': self.when(120), 'outcome': 'PASS',
                'proof': hashlib.sha256(uuid.uuid4().bytes).hexdigest()}

    def review(self, phase='prepare'):
        return checker.verify(self.bundle, 'ad' * 20, 'bc' * 20, self.origin, phase, self.now)

    def test_signature_is_bound_to_exact_input_and_never_approves_deployment(self):
        with tempfile.TemporaryDirectory() as folder:
            pem = str(Path(folder) / 'key.pem')
            args = argparse.Namespace(bundle=Path(folder) / 'bundle.json', signature=Path(folder) / 'sig',
                                      operator_key=Path(folder) / 'public.pem', backend='ad' * 20,
                                      frontend='bc' * 20, ui_origin=self.origin, phase='prepare')
            args.bundle.write_text(json.dumps(self.bundle))
            subprocess.run(['openssl', 'genrsa', '-out', pem, '2048'], capture_output=True, check=True)
            subprocess.run(['openssl', 'rsa', '-in', pem, '-pubout', '-out', str(args.operator_key)],
                           capture_output=True, check=True)
            with self.assertRaisesRegex(checker.Blocked, 'signature'):
                checker.review(args, self.now)
            subprocess.run(['openssl', 'dgst', '-sha256', '-sign', pem, '-out', str(args.signature)],
                           input=args.bundle.read_bytes(), capture_output=True, check=True)
            self.assertEqual({'status': 'LOCAL_EVIDENCE_CHECKED', 'receipts': len(checker.REQUIRED),
                              'phase': 'prepare', 'sharedAccess': False, 'deploymentAuthorized': False},
                             checker.review(args, self.now))
            args.bundle.write_text(json.dumps(self.bundle) + '\n')
            with self.assertRaisesRegex(checker.Blocked, 'signature'):
                checker.review(args, self.now)

    def test_missing_stale_failure_reused_and_unexpected_receipts(self):
        receipts = self.bundle['receipts']
        item = receipts.pop('free_identity')
        with self.assertRaisesRegex(checker.Blocked, 'free_identity'):
            self.review()
        for change in ({'outcome': 'FAILED'}, {'checkedAt': self.when(10)},
                       {'validUntil': self.when(-5)}, {'unexpected': 'extra'},
                       {'id': receipts['inventory']['id']}, {'proof': receipts['inventory']['proof']}):
            receipts['free_identity'] = {**item, **change}
            with self.subTest(field=next(iter(change))), self.assertRaises(checker.Blocked):
                self.review()
        with self.assertRaises(checker.Blocked):
            json.loads('{"ab":1,"ab":2}', object_pairs_hook=checker.strict_pairs)

    def test_no_drift_missing_history_unsafe_origin_or_invalid_period(self):
        for name, value in (('backend', '34' * 20), ('frontend', '32' * 20), ('overlay', '1d' * 32),
                            ('target', 'production'), ('freeMatching', [2, 3]), ('freeMatching', [1, 1, 2]),
                            ('freeActive', True), ('freeValidUntil', self.when(366 * 1440)),
                            ('freeApprovedAt', self.when(1)), ('windowEnd', self.when(-1)),
                            ('oauthCopySeconds', 3000), ('connect', self.origin + '/other')):
            old = self.bundle[name]
            self.bundle[name] = value
            with self.subTest(field=name), self.assertRaises(checker.Blocked):
                self.review()
            self.bundle[name] = old
        for invalid in ('http://ui.fixture.internal', 'https://user@ui.fixture.internal', 'https://127.0.0.1'):
            self.origin = invalid
            self.bundle['connect'] = self.origin + '/connect'
            with self.assertRaises(checker.Blocked):
                self.review()

    def test_two_distinct_phases_and_cutover_order(self):
        with self.assertRaises(checker.Blocked):
            self.review('verify')
        self.bundle['phase'] = 'verify'
        receipts = self.bundle['receipts']
        receipts.update({key: self.receipt(-30 + i) for i, key in enumerate(checker.POST)})
        self.assertEqual(31, self.review('verify')['receipts'])
        for name in ('maintenance', 'oauth_0003_applied', 'jwt_pat_revoked', 'web_mfa_verified',
                     'companies_flag', 'two_company_isolation'):
            old = receipts[name]
            receipts[name] = self.receipt(-1)
            with self.subTest(step=name), self.assertRaisesRegex(checker.Blocked, 'cutover_order'):
                self.review('verify')
            receipts[name] = old
        receipts['free_once'] = self.receipt(-60)
        with self.assertRaisesRegex(checker.Blocked, 'free_once'):
            self.review('verify')

    def test_opt_in_overlay_pins_identities_and_requires_installation_values(self):
        services = json.loads(checker.OVERLAY.read_text())['services']
        for name in ('auth-service', 'api-gateway', 'tenant-service', 'billing-service', 'project-service',
                     'issue-service', 'workflow-service', 'notification-service', 'admin-service', 'oauth-server', 'mcp-server'):
            service = services[name]
            if name != 'oauth-server':
                self.assertEqual('true', service['environment']['TASKA_RPC_CONTEXT_ENABLED'])
            self.assertEqual('/run/identity/tls.crt', service['environment']['TASKA_RPC_TLS_CERTIFICATE'])
            mounts = {v['target']: v for v in service['volumes']}
            self.assertTrue(mounts['/run/identity']['source'].endswith('/' + name))
            for path in (('/run/identity',) if name in ('oauth-server', 'mcp-server')
                         else ('/run/identity', '/run/taska-trust')):
                self.assertTrue(mounts[path]['read_only'])
                self.assertFalse(mounts[path]['bind']['create_host_path'])
        for name in ('tenant-service', 'billing-service'):
            self.assertIn(':?', services[name]['image'])
            self.assertNotIn('ports', services[name])
        self.assertEqual('true', services['tenant-service']['environment']['TASKA_FREE_ENABLED'])
        self.assertIn(':?', services['oauth-server']['environment']['OAUTH_APPLICATION_CONNECT_URI'])


if __name__ == '__main__':
    unittest.main()
