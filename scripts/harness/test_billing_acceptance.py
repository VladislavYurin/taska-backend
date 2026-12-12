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
        for end, status, expected in ((start, 'PASS', 'LOCAL_PASS'), ('b' * 40, 'PASS', 'FAIL'),
                                      (start, 'PARTIAL', 'FAIL'), (start, 'FAIL', 'FAIL')):
            results = [{'checkId': 'grpc-common-lib.verify', 'status': 'PASS'},
                       {'checkId': 'billing-service.verify', 'status': status, 'diagnostic': 'PRIVATE'},
                       {'checkId': 'notification-service.verify', 'status': 'PASS'}]
            with patch.object(suite.h, 'git', side_effect=[start, '', end, '']), \
                 patch.object(suite.h, 'run_checks', return_value=results):
                report = suite.execute(local=True)
            self.assertEqual(expected, report['status'])
            self.assertNotIn('PRIVATE', json.dumps(report))

    def test_partial_runs_never_publish_the_full_verdict(self):
        manifest = suite.h.load_manifest(suite.h.ROOT)
        checks = suite.acceptance_modules(suite.h.ROOT, manifest)
        evidence = [{'checkId': name, 'status': 'PASS'} for name in checks]
        with patch.object(suite.h, 'git', side_effect=['a' * 40, '']), \
             patch.object(suite, 'clean_evidence', return_value=False), \
             patch.object(suite.h, 'run_checks') as runner:
            self.assertEqual('FAIL', suite.execute()['status'])
            runner.assert_not_called()
        with patch.object(suite.h, 'git', side_effect=['a' * 40, '', 'a' * 40, '']), \
             patch.object(suite, 'clean_evidence', return_value=True), \
             patch.object(suite.h, 'run_checks', return_value=evidence):
            self.assertEqual('FAIL', suite.execute()['status'])

    def test_clean_start_checks_both_schema_and_resumable_cutover(self):
        sha = 'a' * 40
        status = {'status': 'PASS', 'cleanup': 'PASS'}
        start = dict(status, sha=sha, fixturesApplied=2,
                     tenantTables={k: len(v['tables']) for k, v in suite.schema_manifest().items()})
        cut = dict(status, sourceSha=sha, lab=True, nextSafeAction='COMPLETE', failures=[],
                   steps=[dict(name=p, status='PASS') for p in suite.cutover.PHASES])
        for a, b, expected in ((start, cut, True), (dict(start, sha='c' * 40), cut, False),
                               (start, dict(cut, steps=cut['steps'][:-1]), False),
                               (start, dict(cut, cleanup='FAIL'), False)):
            with patch.object(suite, 'drill', side_effect=[a, b]):
                self.assertEqual(expected, suite.clean_evidence(suite.h.ROOT, sha))

    def test_restore_must_match_current_sha_run_and_both_tenants(self):
        operation = str(suite.uuid.uuid4())
        a, b = suite.fixtures(operation)
        sha = 'a' * 40
        result = dict(status='PASS', cleanup='PASS', sha=sha, operationId=operation,
                      targetTenant=a['id'], neighborTenant=b['id'], manifestHash='d' * 64, publishedHash='c' * 64,
                      neighborBefore={'B': 'same'}, neighborAfter={'B': 'same'},
                      identitiesBefore='original', identitiesAfter='original',
                      steps=[dict(name=p) for p in suite.restore.PHASES])
        self.assertTrue(suite.restore_evidence(result, sha, operation))
        for change in (dict(sha='b' * 40), dict(operationId=str(suite.uuid.uuid4())), dict(cleanup='FAIL'),
                       dict(targetTenant=b['id']), dict(neighborAfter={'B': 'drift'}),
                       dict(identitiesAfter='different'), dict(publishedHash=''), dict(steps=[])):
            self.assertFalse(suite.restore_evidence({**result, **change}, sha, operation))
