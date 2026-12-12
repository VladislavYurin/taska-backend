"""Exercise the suite against signed, temporary run state without Docker or Maven."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import first_increment_suite as suite

e = suite.e


class Fixture(suite.trusted.TrustedLocal):
    modules = ('api-gateway',)

    def prepare(self):
        if not self.skip_package:
            raise AssertionError('Second build')
        for options, expected in (('-Xmx256m', '-Xmx256m -XX:TieredStopAtLevel=1'),
                                  ('-XX:TieredStopAtLevel=2', '-XX:TieredStopAtLevel=2')):
            env = {'JAVA_TOOL_OPTIONS': options}
            self.configure_service('api-gateway', env, {})
            if env.get('JAVA_TOOL_OPTIONS') != expected:
                raise AssertionError('Unexpected local JVM profile')
        self.state['jarRevisions'] = suite.hashes(self.modules)
        self.start_applications()

    def start_applications(self):
        pass

    def scenarios(self):
        e.require(True, 'fixture assertion')
        return {'ran': 'PASS'}

    def cleanup(self):
        self.state['cleanupStatus'] = 'PASS'
        self.store.save(self.state)


class FirstIncrementTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.jar = self.root / 'app.jar'
        self.source = {'sourceHead': 'a' * 40, 'sourceTree': 'b' * 40, 'dirty': False}
        stack.enter_context(patch.object(suite, 'ROOT', self.root))
        stack.enter_context(patch.object(suite.trusted, '__file__', str(self.root / 'scripts/harness/trusted.py')))
        stack.enter_context(patch.object(e, 'ASSERTIONS', 0))
        stack.enter_context(patch.object(e, 'packaged_jar', return_value=self.jar))
        self.revision = stack.enter_context(patch.object(e, 'source', return_value=self.source))
        self.build = stack.enter_context(patch.object(e, 'run_command', side_effect=self.package))
        self.output = stack.enter_context(redirect_stdout(io.StringIO()))
        self.progress = stack.enter_context(redirect_stderr(io.StringIO()))

    def package(self, argv, root, timeout):
        self.jar.write_bytes(b'packaged')
        os.utime(self.jar, ns=(time.time_ns(), time.time_ns()))

    def run_pair(self):
        cases = {'one': (Fixture, 'ran'), 'two': (Fixture, 'ran')}
        with patch.object(suite, 'SCENARIOS', cases):
            return suite.execute(list(cases))

    def test_catalog_and_invalid_selection_do_not_build(self):
        self.assertEqual(suite.main(['--list']), 0)
        self.assertEqual(json.loads(self.output.getvalue())['scenarios'], list(suite.SCENARIOS))
        for case, marker in suite.SCENARIOS.values():
            self.assertTrue(issubclass(case, suite.trusted.TrustedLocal))
            self.assertIn(marker, Path(suite.__file__).with_name(case.__module__ + '.py').read_text())
        for args in (['--scenario', 'mcp-native'], ['--scenario', '../x.py'],
                     ['--scenario', 'issue-acl'] * 2, ['--list', '--scenario', 'issue-acl']):
            with self.assertRaises(SystemExit) as error:
                suite.main(args)
            self.assertEqual(error.exception.code, 2)
        self.build.assert_not_called()

    def test_one_fresh_build_two_signed_clean_runs(self):
        report = self.run_pair()
        self.assertEqual(report['status'], 'PASS', report)
        self.assertEqual(report['source'], self.source)
        self.assertEqual(report['jars'], suite.hashes(Fixture.modules))
        self.assertEqual(len({row['runId'] for row in report['results']}), 2)
        for row in report['results']:
            self.assertEqual((row['assertions'], row['status'], row['cleanup']), (1, 'PASS', 'PASS'))
        self.build.assert_called_once()
        self.assertIn('api-gateway,!:taska-parent', self.build.call_args.args[0])

    def test_empty_dirty_and_stale_are_not_runs(self):
        self.assertEqual(suite.execute([])['status'], 'FAIL')
        self.revision.return_value = dict(self.source, dirty=True)
        self.assertEqual(self.run_pair()['status'], 'FAIL')
        self.build.assert_not_called()
        self.revision.return_value = self.source
        self.build.side_effect = None
        self.jar.write_bytes(b'stale')
        os.utime(self.jar, (1, 1))
        self.assertEqual(self.run_pair()['results'], [])

    def test_changed_checkout_or_copied_jar_stops_the_suite(self):
        for field, value in [('sourceHead', 'c' * 40), ('sourceTree', 'd' * 40), ('dirty', True)]:
            with patch.object(Fixture, 'scenarios', side_effect=lambda: self.switch(field, value)):
                self.assert_stopped()
            self.revision.return_value = self.source
        prepare = Fixture.prepare

        def overwrite(local):
            self.jar.write_bytes(b'other build')
            prepare(local)

        with patch.object(Fixture, 'prepare', overwrite), patch.object(Fixture, 'scenarios') as body:
            self.assert_stopped()
            body.assert_not_called()

    def switch(self, field, value):
        self.revision.return_value = dict(self.source, **{field: value})
        e.require(True, 'ran')
        return {'ran': 'PASS'}

    def assert_stopped(self):
        report = self.run_pair()
        self.assertEqual(report['status'], 'FAIL')
        self.assertEqual(len(report['results']), 1)
        return report

    def test_missing_run_no_assertion_missing_marker_or_skip(self):
        with patch.object(suite.trusted, 'main', return_value=None):
            self.assert_stopped()
        with patch.object(Fixture, 'scenarios', return_value={'ran': 'PASS'}):
            self.assert_stopped()
        for evidence in ({}, {'ran': 'SKIPPED'}, {'ran': 'PASS', 'other': 'BLOCKED'}):
            with patch.object(Fixture, 'scenarios', side_effect=lambda: e.require(True, 'ran') or evidence):
                self.assert_stopped()

    def test_cleanup_and_state_must_be_verified(self):
        def tamper(local):
            local.store.path(local.state['runId']).write_text('{}')

        for cleanup in (lambda local: None, tamper):
            with patch.object(Fixture, 'cleanup', cleanup):
                self.assertEqual(self.assert_stopped()['results'][0]['cleanup'], 'UNCONFIRMED')

    def test_wrong_report_or_missing_receipt_blocks_success(self):
        original = e.private_json

        def replace(path, data):
            if path.name == 'trusted-rpc-report.json':
                if field is None:
                    return
                data = dict(data, **{field: 'other'})
            original(path, data)

        for field in (None, 'status', 'scenario', 'source', 'jars', 'cleanup', 'ran'):
            with patch.object(e, 'private_json', side_effect=replace):
                self.assert_stopped()

    def test_private_failure_does_not_reach_console_or_summary(self):
        with patch.object(Fixture, 'scenarios', side_effect=e.Failure('private-diagnostic')):
            report = self.assert_stopped()
        self.assertEqual(report['results'][0]['cleanup'], 'PASS')
        self.assertNotIn('private-diagnostic', json.dumps(report) + self.output.getvalue() + self.progress.getvalue())
