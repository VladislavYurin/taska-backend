"""The CI bootstrap can retry downloads. It must never retry tests."""
import contextlib
import io
from pathlib import Path
import shutil
import subprocess
import tempfile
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

    def test_pinned_wrapper_handles_downloader_errors_and_reuses_ci_cache_offline(self):
        # Exercise the repository's actual shell wrapper. Only the download program and
        # the small distribution are fixtures. The isolated PATH has no network tools.
        root = Path(__file__).resolve().parents[2]
        for tool, message in (('wget', 'wget: unable to resolve host address'),
                              ('curl', 'curl: (28) Operation timed out')):
            with self.subTest(tool=tool), tempfile.TemporaryDirectory() as work:
                tmp = Path(work)
                for command in ('uname', 'dirname', 'basename', 'tr', 'mktemp', 'mkdir', 'rm', 'unzip'):
                    (tmp / command).symlink_to(shutil.which(command))
                command = tmp / tool
                command.write_text('#!/bin/sh\necho "' + message + '" >&2\nexit 7\n')
                command.chmod(0o700)
                env = {'PATH': work, 'HOME': work, 'MAVEN_USER_HOME': str(tmp / 'wrapper-home')}
                def run():
                    return subprocess.run(['./mvnw', '--version'], cwd=root, env=env,
                                          capture_output=True, timeout=15)

                failed = run()
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn(message.encode(), failed.stderr)
                self.assertIn((tool + ': Failed to fetch ').encode(), failed.stderr)
                self.assertEqual(self.invoke([failed.stderr, b'']), (0, [call(5)]))

                # The wrapper created the version directory. Use its pinned URL hash,
                # just as mvnw does when resolving an existing distribution.
                url = next(line.split('=', 1)[1].strip() for line in
                           (root / '.mvn/wrapper/maven-wrapper.properties').read_text().splitlines()
                           if line.startswith('distributionUrl='))
                digest = 0
                for char in url:
                    digest = (digest * 31 + ord(char)) % (1 << 32)
                dists = tmp / 'wrapper-home/wrapper/dists'
                version, = dists.iterdir()
                mvn = version / format(digest, 'x') / 'bin/mvn'
                mvn.parent.mkdir(parents=True)
                mvn.write_text('#!/bin/sh\ntest "$1" = "--version"\n')
                self.assertEqual(list(dists.glob('*/*/bin/mvn')), [mvn])
                mvn.chmod(0o700)
                self.assertEqual(run().returncode, 0)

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

    def test_only_the_transfer_probe_and_single_module_check_use_retry_options(self):
        workflow = (Path(__file__).resolve().parents[2] / '.github/workflows/pr-check.yml').read_text()
        options = workflow.split('  MAVEN_TRANSFER_ARGS: >-\n', 1)[1].split('\n\n', 1)[0].split()
        self.assertCountEqual(options, ['-Daether.connector.http.retryHandler.' + value for value in (
            'serviceUnavailable=429', 'count=3', 'interval=10000', 'intervalMax=60000')])
        binding = 'MAVEN_ARGS: ${{ env.MAVEN_TRANSFER_ARGS }}'
        self.assertEqual(workflow.count(binding), 2)
        prepare, modules = workflow.split('  java-build:', 1)
        self.assertIn(binding + '\n        run: python3 -B scripts/harness/check_maven_transfer.py', prepare)
        self.assertLess(prepare.index('prepare_maven.py'), prepare.index('check_maven_transfer.py'))
        check = 'run: python3 scripts/harness.py check --module ${{ matrix.mod.module }}'
        self.assertIn(binding + '\n        ' + check + '\n', modules)
        self.assertEqual(modules.count('check --module'), 1)
        self.assertNotIn('continue-on-error', modules.split('      - name: Upload surefire reports')[0])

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
