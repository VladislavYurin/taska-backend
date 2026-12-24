"""The isolated SDK runner must fail closed even when Maven exits successfully."""
import json
import io
import runpy
import sys
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import e2e as e
from mcp_native_e2e import NativeMcpLocal, create_owned_project


class NativeMcpRunnerTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        root = Path(work.name)
        store = e.StateStore(root)
        state = store.create('c' * 16, 'local', 'native-mcp', '')
        self.local = NativeMcpLocal(root, store, state)
        self.report = root / 'mcp-server/target/surefire-reports/TEST-ru.taska.mcp.McpComposeE2EIT.xml'
        self.report.parent.mkdir(parents=True)
        self.key = 'TASKA_MCP_NATIVE_FIXTURE'
        self.fixture = {'read': 'test-only-sentinel'}
        self.file = self.local.material / 'mcp-fixture.json'
        self.success = '<testsuite tests="1" failures="0" errors="0" skipped="0"/>'

    def test_old_interpreter_fails_before_creating_a_run(self):
        runner = Path(__file__).resolve().parents[2] / 'mcp-server/src/test/compose/run.py'
        errors = io.StringIO()
        with patch.object(sys, 'version_info', (3, 9, 0)), patch.object(sys, 'argv', [str(runner)]), \
                patch.object(sys, 'stderr', errors), patch.object(e.StateStore, 'create') as create:
            with self.assertRaises(SystemExit) as stopped:
                runpy.run_path(str(runner), run_name='__main__')
            self.assertEqual(stopped.exception.code, 2)
            create.assert_not_called()
        self.assertIn('Python 3.10 or newer', errors.getvalue())

    def test_only_path_is_passed_and_removed_on_failure_and_success(self):
        for failed in (False, True):
            with self.subTest(failed=failed), patch.dict(os.environ, {self.key: 'previous'}):
                def execute(argv, *_args, **_kwargs):
                    self.assertEqual(self.file, Path(os.environ[self.key]))
                    self.assertEqual(self.fixture, json.loads(self.file.read_text()))
                    self.assertEqual(0o600, self.file.stat().st_mode & 0o777)
                    self.assertNotIn(self.fixture['read'], ' '.join(argv))
                    if failed:
                        raise e.Failure('interrupted SDK')
                    self.report.write_text(self.success)

                with patch.object(e, 'run_command', side_effect=execute):
                    if failed:
                        with self.assertRaisesRegex(e.Failure, 'interrupted SDK'):
                            self.local.verify_sdk(self.fixture)
                    else:
                        self.local.verify_sdk(self.fixture)
                self.assertEqual('previous', os.environ[self.key])
                self.assertFalse(self.file.exists())

    def test_missing_stale_empty_failed_and_skipped_reports_are_rejected(self):
        for state in ('missing', 'stale', 'empty', 'errors', 'failures', 'skipped'):
            with self.subTest(state=state), patch.dict(os.environ):
                os.environ.pop(self.key, None)
                self.report.unlink(missing_ok=True)
                if state == 'stale':
                    self.report.write_text(self.success)

                def execute(*_args, **_kwargs):
                    if state == 'empty':
                        self.report.write_text(self.success.replace('tests="1"', 'tests="0"'))
                    elif state not in ('missing', 'stale'):
                        self.report.write_text(self.success.replace(state + '="0"', state + '="1"'))

                with patch.object(e, 'run_command', side_effect=execute), self.assertRaises(e.Failure):
                    self.local.verify_sdk(self.fixture)
                self.assertNotIn(self.key, os.environ)
                self.assertFalse(self.file.exists())


class ProjectPreparationTest(unittest.TestCase):
    def test_ambiguous_responses_keep_the_same_payload_and_key(self):
        created = {'id': 'owned-project'}
        client = Mock()
        client.request.side_effect = [e.Blocked('network outcome unknown'), Mock(status=504),
                                      Mock(status=503), Mock(status=201, json=lambda: created)]
        payload = {'projectKey': 'E2E', 'name': 'Owned project'}
        with patch('mcp_native_e2e.time.monotonic', return_value=0), patch('mcp_native_e2e.time.sleep'):
            self.assertEqual(created, create_owned_project(client, payload))
        calls = client.request.call_args_list
        self.assertEqual(4, len(calls))
        self.assertTrue(all(call == calls[0] for call in calls))
        self.assertEqual(('POST', '/api/v1/projects', payload), calls[0].args[:3])
        self.assertTrue(calls[0].args[3]['Idempotency-Key'])

    def test_business_denials_and_server_errors_are_not_retried(self):
        for status in (400, 401, 403, 409, 500):
            with self.subTest(status=status):
                client = Mock()
                client.request.return_value = Mock(status=status)
                with patch('mcp_native_e2e.time.monotonic', return_value=0), self.assertRaises(e.Failure):
                    create_owned_project(client, {})
                self.assertEqual(1, client.request.call_count)

    def test_exhausted_budget_and_late_success_cannot_pass(self):
        for status in (201, 504):
            with self.subTest(status=status):
                client = Mock()
                client.request.return_value = Mock(status=status)
                with patch('mcp_native_e2e.time.monotonic', side_effect=[0, 0, 60]), self.assertRaises(e.Blocked):
                    create_owned_project(client, {})
                self.assertEqual(1, client.request.call_count)
