"""The CI bootstrap can retry downloads. It must never retry tests."""
import contextlib
import io
from pathlib import Path
import subprocess
import unittest
from unittest.mock import call, patch

import prepare_maven


class MavenPreparationTest(unittest.TestCase):
    def invoke(self, failures):
        output = io.StringIO()
        with patch.object(prepare_maven.subprocess, 'run') as run, \
                patch.object(prepare_maven.time, 'sleep') as sleep, \
                contextlib.redirect_stderr(output), contextlib.redirect_stdout(output):
            run.side_effect = [subprocess.CompletedProcess([], 7 if err else 0, b'', err)
                               for err in failures]
            result = prepare_maven.prepare([5, 15])
        self.assertNotIn('private.example', output.getvalue())
        self.assertEqual(run.call_args_list,
                         [call(['./mvnw', '--version'], capture_output=True)] * len(failures))
        return result, sleep.call_args_list

    def test_existing_cache_and_transient_errors(self):
        self.assertEqual(self.invoke([b'']), (0, []))
        for tool in (b'wget', b'curl'):
            error = tool + b': Failed to fetch https://private.example/download'
            self.assertEqual(self.invoke([error, b'']), (0, [call(5)]))
            self.assertEqual(self.invoke([error] * 3), (7, [call(5), call(15)]))

    def test_configuration_and_checksum_errors_stop_immediately(self):
        for error in (b'invalid distributionUrl', b'checksum mismatch'):
            self.assertEqual(self.invoke([error]), (7, []))
        for delays in ([1, 2, 3], [0], [False], [31]):
            with self.assertRaises(ValueError):
                prepare_maven.prepare(delays)

    def test_ci_calls_verify_exactly_once_after_preparation(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows/pr-check.yml').read_text()
        prepare = 'run: python3 -B scripts/harness/prepare_maven.py'
        verify = 'run: python3 scripts/harness.py check --module'
        self.assertEqual(workflow.count(prepare), 1)
        self.assertEqual(workflow.count(verify), 1)
        self.assertLess(workflow.index(prepare), workflow.index(verify))

    def test_only_the_shared_job_downloads_and_modules_reuse_its_distribution(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows/pr-check.yml').read_text()
        prepare, modules = workflow.split('  java-build:', 1)
        self.assertIn('prepare_maven.py', prepare)
        self.assertNotIn('prepare_maven.py', modules)
        self.assertIn('needs: harness', modules)
        artifact = 'name: maven-wrapper-${{ github.run_id }}'
        self.assertEqual(prepare.count(artifact), 1)
        self.assertEqual(modules.count(artifact), 1)
        self.assertIn('!${{ runner.temp }}/wrapper-home/wrapper/dists/**/mvnw.url', prepare)
        self.assertIn('if-no-files-found: error', prepare)
        self.assertIn('MAVEN_USER_HOME: ${{ runner.temp }}/wrapper-home', prepare)
        self.assertIn('path: ${{ runner.temp }}/wrapper-home/wrapper/dists', modules)
        self.assertIn('export MAVEN_USER_HOME="$RUNNER_TEMP/wrapper-home"', modules)
        self.assertIn('>> "$GITHUB_ENV"', modules)
        self.assertLess(modules.index('actions/download-artifact@v4'),modules.index('./mvnw --version'))
        self.assertLess(modules.index('./mvnw --version'),modules.index('check --module'))
