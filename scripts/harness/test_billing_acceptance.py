"""Negative regressions for the append-only acceptance result."""
import json
import unittest
from unittest.mock import patch

import billing_acceptance as suite


class Evidence(unittest.TestCase):
    def test_billing_and_authoritative_notifications_are_both_mandatory(self):
        manifest = suite.h.load_manifest(suite.h.ROOT)
        checks = suite.acceptance_modules(suite.h.ROOT, manifest)
        self.assertIn('notification-service.verify', checks)
        self.assertIn('billing-service.verify', checks)
        manifest['checks'] = [c for c in manifest['checks'] if c['id'] != 'notification-service.verify']
        with self.assertRaises(suite.h.Invalid):
            suite.acceptance_modules(suite.h.ROOT, manifest)

    def test_sha_drift_failure_skip_and_partial_evidence_cannot_be_published_as_success(self):
        start = 'a' * 40
        for end, status, expected in ((start, 'PASS', 'PASS'), ('b' * 40, 'PASS', 'FAIL'),
                                      (start, 'PARTIAL', 'FAIL'), (start, 'FAIL', 'FAIL')):
            results = [{'checkId': 'grpc-common-lib.verify', 'status': 'PASS'},
                       {'checkId': 'billing-service.verify', 'status': status, 'diagnostic': 'PRIVATE'},
                       {'checkId': 'notification-service.verify', 'status': 'PASS'}]
            with patch.object(suite.h, 'git', side_effect=[start, '', end, '']), \
                 patch.object(suite.h, 'run_checks', return_value=results):
                report = suite.execute()
            self.assertEqual(expected, report['status'])
            self.assertNotIn('PRIVATE', json.dumps(report))
