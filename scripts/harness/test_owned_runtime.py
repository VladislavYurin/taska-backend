"""Секретные материалы, runtime checksum и реальный порядок entrypoint/command."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

import e2e as e
from owned_runtime import OwnedRuntime, write_archive


class Parent:
    def configure_container(self, name, service):
        pass

    def activate(self, name, kid):
        (self.material / name / 'active.signing.json').write_text(kid)

    def cleanup(self):
        self.state['cleanupStatus'] = 'PASS'


class Runtime(OwnedRuntime, Parent):
    pass


class OwnedRuntimeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.jar = self.root / 'source.jar'; self.jar.write_bytes(b'owned-jar')
        self.identity = self.root / 'identity'; self.identity.mkdir()
        (self.identity / 'active.signing.json').write_text('owned-test-material')
        self.digest = hashlib.sha256(self.jar.read_bytes()).hexdigest()

    def service(self):
        runner = Runtime.__new__(Runtime)
        runner.state = {'jarRevisions': {'auth-service': self.digest}}
        service = {'entrypoint': ['java', '-jar', '/app/app.jar'],
                   'volumes': ['/source.jar:/app/app.jar:ro', '/private:/run/identity:ro',
                               '/other:/untouched:ro'], 'environment': {'UNCHANGED': 'owned'}}
        runner.configure_container('auth-service', service)
        return service

    def test_archive_has_operator_owner_private_group_and_unchanged_bytes(self):
        path = self.root / 'runtime.tar'
        write_archive(path, self.jar, self.identity, os.getgid())
        self.assertEqual(0o600, path.stat().st_mode & 0o777)
        with tarfile.open(path) as archive:
            self.assertEqual(b'owned-jar', archive.extractfile('app/app.jar').read())
            self.assertEqual(b'owned-test-material', archive.extractfile('run/identity/active.signing.json').read())
            for member in archive.getmembers():
                self.assertEqual(0, member.uid)
                self.assertEqual(os.getgid(), member.gid)
                self.assertEqual(0, member.mode & 0o227)

    def test_symlink_cannot_export_another_identity(self):
        (self.identity / 'outside').symlink_to(self.jar)
        with self.assertRaises(e.Invalid):
            write_archive(self.root / 'runtime.tar', self.jar, self.identity, os.getgid())

    def test_runtime_keeps_other_mounts_and_environment(self):
        service = self.service()
        self.assertEqual(['/other:/untouched:ro', '/app', '/run/identity'], service['volumes'])
        self.assertEqual({'UNCHANGED': 'owned'}, service['environment'])

    def test_invalid_revision_stops_before_container_start(self):
        runner = Runtime.__new__(Runtime); runner.state = {'jarRevisions': {'auth-service': 'invalid'}}
        with self.assertRaises(e.Invalid):
            runner.configure_container('auth-service', {'volumes': []})

    def check_bootstrap(self, digest_result):
        service = self.service()
        tools = self.root / 'bin'; tools.mkdir()
        marker = self.root / 'jvm-started'
        for name, body in [('sha256sum', '#!/bin/sh\ncat >"$DIGEST_INPUT"\nexit '+str(digest_result)+'\n'),
                           ('java', '#!/bin/sh\ntouch "$MARKER"\n')]:
            path = tools / name; path.write_text(body); path.chmod(0o700)
        digest_input = self.root / 'digest-input'
        env = dict(os.environ, PATH=str(tools)+os.pathsep+os.environ.get('PATH',''),
                   MARKER=str(marker), DIGEST_INPUT=str(digest_input))
        command = service['entrypoint'] + service['command']
        result = subprocess.run(command, env=env, capture_output=True, timeout=5)
        self.assertEqual(self.digest + '  /app/app.jar\n', digest_input.read_text())
        return result.returncode, marker.exists()

    def test_wrong_digest_prevents_jvm_even_when_image_had_java_entrypoint(self):
        status, started = self.check_bootstrap(1)
        self.assertNotEqual(0, status)
        self.assertFalse(started)

    def test_accepted_digest_starts_jvm(self):
        status, started = self.check_bootstrap(0)
        self.assertEqual(0, status)
        self.assertTrue(started)

    def prepared(self):
        runner = Runtime.__new__(Runtime)
        runner.root = runner.dir = self.root
        runner.material = self.root / 'material'
        runner.material.mkdir()
        directory = runner.material / 'auth-service'; directory.mkdir()
        (directory / 'active.signing.json').write_text('one')
        (self.root / 'jars').mkdir()
        (self.root / 'jars/auth-service.jar').write_bytes(self.jar.read_bytes())
        runner.project = 'taska-owned-test'
        runner.state = {'jarRevisions': {'auth-service': self.digest}, 'ownerNonce': 'owned'}
        runner.verify_daemon = Mock()
        runner.applications = Mock(return_value=['auth-service'])
        runner.compose = Mock(return_value='a' * 64)
        runner.store = Mock()
        runner._runtime_installed = False
        runner._runtime_volumes = set()
        return runner

    @staticmethod
    def inspection(nonce='owned'):
        return json.dumps({'labels': {e.LABEL: nonce, 'com.docker.compose.project': 'taska-owned-test'},
                           'mounts': [{'Name': c * 64, 'Type': 'volume', 'Destination': path}
                                      for c, path in [('b', '/app'), ('c', '/run/identity')]]})

    def test_foreign_container_is_rejected_before_delivery(self):
        runner = self.prepared()
        with patch('owned_runtime.e.run_command', return_value=self.inspection('foreign')), \
                patch('owned_runtime.subprocess.run') as delivery:
            with self.assertRaises(e.Invalid):
                runner.install_runtime()
        delivery.assert_not_called()
        self.assertFalse(runner._runtime_installed)

    def test_changed_jar_is_rejected_before_delivery(self):
        runner = self.prepared()
        (self.root / 'jars/auth-service.jar').write_bytes(b'changed')
        with patch('owned_runtime.e.run_command', return_value=self.inspection()), \
                patch('owned_runtime.subprocess.run') as delivery:
            with self.assertRaises(e.Invalid):
                runner.install_runtime()
        delivery.assert_not_called()

    def test_incomplete_delivery_does_not_mark_runtime_ready(self):
        runner = self.prepared()
        with patch('owned_runtime.e.run_command', return_value=self.inspection()), \
                patch('owned_runtime.subprocess.run', return_value=Mock(returncode=1)):
            with self.assertRaises(e.Failure):
                runner.install_runtime()
        self.assertFalse(runner._runtime_installed)

    def permissions(self, user, owner):
        runner = self.prepared(); group = str(os.getgid())
        runner.compose.return_value = '\n'.join([user, owner + ':' + group + ':440',
            owner + ':' + group + ':550', owner + ':' + group + ':440'])
        runner.verify_runtime_permissions()

    def test_operator_owned_runtime_is_readable_by_nonroot_application(self):
        self.permissions('501', '0')

    def test_docker_remapping_archive_owner_to_application_is_rejected(self):
        with self.assertRaises(e.Failure):
            self.permissions('501', '501')

    def test_root_application_cannot_claim_readonly_runtime(self):
        with self.assertRaises(e.Failure):
            self.permissions('0', '0')

    def test_rotation_delivers_new_material_and_propagates_delivery_failure(self):
        runner = self.prepared(); runner._runtime_installed = True
        runner.activate('auth-service', 'two')
        self.assertEqual('two', runner.compose.call_args.kwargs['input_text'])
        runner.compose.side_effect = e.Failure('delivery failed')
        with self.assertRaises(e.Failure):
            runner.activate('auth-service', 'three')

    def test_cleanup_reports_owned_volume_leftover_without_pruning(self):
        runner = self.prepared(); runner._runtime_volumes = {'b' * 64}
        with patch('owned_runtime.e.run_command', return_value='b' * 64) as command:
            with self.assertRaises(e.Failure):
                runner.cleanup()
        self.assertEqual('PARTIAL', runner.state['cleanupStatus'])
        self.assertEqual(['docker', 'volume', 'ls', '-q', '--filter', 'name=^' + 'b' * 64 + '$'],
                         command.call_args.args[0])


if __name__ == '__main__':
    unittest.main()
