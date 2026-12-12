"""Run release validator with disposable, synthetic evidence only."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location(
    'release_gate', Path(__file__).resolve().parents[1] / 'operations/release_gate.py')
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


class ReleaseGateTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.sha = 'a' * 40
        for name in gate.REQUIRED:
            self.write(name)

    def write(self, name, **updates):
        receipt = dict(sourceSHA=self.sha, environment='isolated', check=name, status='PASS',
                       checks={case: 'PASS' for case in gate.REQUIRED[name]}, findings=[])
        receipt.update(updates)
        (self.directory / (name + '.json')).write_text(json.dumps(receipt))

    def result(self):
        return gate.evaluate(self.directory, self.sha, 'isolated', True)

    def test_missing_or_invalid_evidence_directory_is_not_an_empty_set(self):
        link = self.directory / 'redirect'
        link.symlink_to(self.directory, target_is_directory=True)
        for path in (self.directory / 'absent', self.directory / 'auth.json', link):
            report = gate.evaluate(path, self.sha, 'isolated', True)
            self.assertEqual(report['goNoGo'], 'NO_GO')
            self.assertEqual(report['checks']['receipts'], 'INVALID')
            self.assertEqual(report['missingEvidence'], [])
        (self.directory / 'ui.json').unlink()
        self.assertEqual(self.result()['checks']['ui'], 'MISSING')

    def test_malformed_fields_are_distinct_from_failed_checks(self):
        for field in ('sourceSHA', 'status', 'environment', 'checks'):
            self.write('auth', **{field: None})
            self.assertEqual(self.result()['checks']['auth'], 'INVALID')
        for value in (False, None, 1, [], {}):
            checks = dict.fromkeys(gate.REQUIRED['auth'], 'PASS')
            checks[next(iter(checks))] = value
            self.write('auth', checks=checks)
            self.assertEqual(self.result()['checks']['auth'], 'INVALID')
        self.write('auth', status='FAIL')
        self.assertEqual(self.result()['checks']['auth'], 'FAIL')

    def test_requires_identical_environment_commit_and_clean_checkout(self):
        self.assertEqual(self.result()['goNoGo'], 'GO')
        self.assertEqual(self.result(), self.result())
        self.assertEqual(gate.evaluate(self.directory, self.sha, 'isolated', False)['goNoGo'], 'NO_GO')
        self.write('ui', sourceSHA='b' * 40)
        self.assertEqual(self.result()['checks']['ui'], 'SHA_MISMATCH')
        self.write('ui', environment='stage')
        self.assertEqual(self.result()['checks']['ui'], 'ENVIRONMENT_MISMATCH')

    def test_all_required_categories_and_each_readiness_fact_are_mandatory(self):
        for name in gate.REQUIRED:
            (self.directory / (name + '.json')).unlink()
            self.assertEqual(self.result()['missingEvidence'], [name])
            self.write(name, checks={})
            self.assertEqual(self.result()['checks'][name], 'INCOMPLETE')
            self.write(name, status='PARTIAL')
            self.assertEqual(self.result()['goNoGo'], 'NO_GO')
            self.write(name)
        checks = dict.fromkeys(gate.REQUIRED['policy'], 'PASS')
        checks['liveReadiness'] = 'FAIL'
        self.write('policy', checks=checks)
        self.assertEqual(self.result()['goNoGo'], 'NO_GO')

    def test_high_and_critical_findings_override_green_checks(self):
        for severity in ['CRITICAL', 'HIGH']:
            self.write('auth', findings=[severity, severity, 'INFO'])
            self.assertEqual(self.result()['goNoGo'], 'NO_GO')
            self.assertEqual(self.result()['findings'][0]['count'], 2)
        self.write('auth', findings=['LOW'])
        self.assertEqual(self.result()['goNoGo'], 'GO')

    def test_local_billing_results_do_not_replace_recovery_evidence(self):
        required = gate.REQUIRED['TAS-378']
        for field in ('cleanStart', 'restore', 'latePaymentAfterRestore'):
            self.assertIn(field, required)
            self.write('TAS-378', checks={key: 'PASS' for key in required if key != field})
            self.assertEqual('INCOMPLETE', self.result()['checks']['TAS-378'])
        self.write('TAS-378', status='LOCAL_PASS')
        self.assertEqual('NO_GO', self.result()['goNoGo'])
        self.write('TAS-378')
        self.assertEqual('GO', self.result()['goNoGo'])

    def test_invalid_input_is_never_reflected(self):
        item = self.directory / 'auth.json'
        for data in (b'{', b'{"a":1,"a":2}', b'X' * (gate.LIMIT + 1), b'\xff'):
            item.write_bytes(data)
            self.assertEqual(self.result()['checks']['auth'], 'INVALID')
        self.write('auth', findings=['PRIVATE-MARKER'])
        report = self.result()
        self.assertEqual(report['goNoGo'], 'NO_GO')
        self.assertNotIn('PRIVATE-MARKER', json.dumps(report))
        item.unlink()
        item.symlink_to(self.directory / 'ui.json')
        self.assertEqual(self.result()['checks']['auth'], 'INVALID')
