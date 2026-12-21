"""Merged configuration only. No live .env, services, ports, credentials or Docker daemon."""
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
CONFIGURE_PATH = HERE.parent / 'oauth-stage' / 'configure.py'
SPEC = importlib.util.spec_from_file_location('configure', CONFIGURE_PATH)
configure = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(configure)


@unittest.skipUnless(shutil.which('docker'), 'run from checkout with Docker Compose installed')
class ComposeTest(unittest.TestCase):
    def test_stage_environment(self):
        root = HERE.parents[1]
        with tempfile.TemporaryDirectory() as temp:
            paths = [root / ('docker-compose' + suffix) for suffix in (
                '.yml', '.oauth.yml', '.oauth.stage.yml', '.native.stage.json')] + [HERE / 'native.compose.yml']
            args = ['docker', 'compose', '--env-file', '.env', '--profile', 'oauth']
            required = set()
            for source in paths:
                shutil.copyfile(source, Path(temp) / source.name)
                required.update(re.findall(r'\$\{(\w+):?\?', source.read_text()))
                args.extend(['-f', source.name])
            values = {k: 'fixture' for k in required}
            values.update(POSTGRES_USER='operator', POSTGRES_PASSWORD='operator-only',
                          TASKA_NATIVE_ROOT='/srv/fixture', TASKA_NATIVE_CLI_DIR='/etc/fixture',
                          KAFKA_BOOTSTRAP_SERVERS='fixture:9092', NOTIFICATION_MAIL_HOST='smtp.fixture',
                          UNRELATED_SECRET='must-not-leak')
            tenant_dbs = ('issue', 'project', 'workflow', 'notification')
            databases = tenant_dbs + ('auth', 'admin')
            for name in databases:
                prefix = 'ADMIN_RO_' + name.upper() + '_R2DBC_'
                values[prefix + 'USERNAME'] = 'admin_ro_' + name + '_db'
                values[prefix + 'PASSWORD'] = 'reader-only-' + name
            (Path(temp) / '.env').write_text((root / '.env.docker.example').read_text() + '\n'
                                             + ''.join(k + '=' + v + '\n' for k, v in values.items()))
            env = {k: os.environ[k] for k in ('PATH', 'HOME')}
            result = subprocess.run(args + ['config', '--format', 'json'], cwd=temp, env=env,
                                    text=True, capture_output=True, check=True)
            services = json.loads(result.stdout)['services']
            build_services = [name for name, service in services.items() if 'build' in service]
            self.assertCountEqual(build_services, configure.NATIVE_BUILD_SERVICES)
            for name in build_services:
                additional_contexts = services[name]['build'].get('additional_contexts') or {}
                self.assertFalse(any(context.startswith('service:') for context in additional_contexts.values()))
            for name in tenant_dbs:
                app = services[name + '-service']['environment']
                self.assertFalse(set(app) & {'POSTGRES_USER', 'POSTGRES_PASSWORD', 'UNRELATED_SECRET'})
                self.assertNotIn('operator-only', app.values())
                self.assertFalse(any(key.startswith('ADMIN_RO_') for key in app))
                self.assertEqual('taska_' + name + '_app', app[name.upper() + '_SPRING_R2DBC_USERNAME'])
                self.assertTrue(app[name.upper() + '_SPRING_LIQUIBASE_URL'])
                self.assertEqual('operator-only', services[name + '-db']['environment']['POSTGRES_PASSWORD'])
            self.assertEqual('smtp.fixture', services['notification-service']['environment']['NOTIFICATION_MAIL_HOST'])
            self.assertEqual('fixture:9092', services['issue-service']['environment']['KAFKA_BOOTSTRAP_SERVERS'])
            self.assertEqual('true', services['billing-service']['environment']['TASKA_BILLING_FREE_ONLY'])
            roles = services['admin-ro-roles']
            self.assertEqual(['roles'], roles['command'])
            self.assertEqual({name + '-db' for name in databases}, set(roles['depends_on']))
            for dependency in roles['depends_on'].values():
                self.assertEqual('service_healthy', dependency['condition'])
            self.assertEqual(20, len(roles['environment']))
            grants = services['admin-ro-grants']
            self.assertEqual(['grants'], grants['command'])
            self.assertEqual({'admin-ro-roles'}, set(grants['depends_on']))
            self.assertFalse(any(k.startswith('ADMIN_RO_') and k.endswith('_PASSWORD')
                                 for k in grants['environment']))
            for service in [name + '-service' for name in tenant_dbs] + ['admin-service', 'admin-ro-grants']:
                dependencies = services[service]['depends_on']
                self.assertEqual('service_completed_successfully', dependencies['admin-ro-roles']['condition'])
            for name in databases:
                self.assertNotIn('admin-ro-grants', services[name + '-service']['depends_on'])
                prefix = 'ADMIN_RO_' + name.upper() + '_R2DBC_'
                expected = 'taska_' + name + '_admin' if name in tenant_dbs else 'admin_ro_' + name + '_db'
                for service in ('admin-ro-roles', 'admin-service'):
                    settings = services[service]['environment']
                    self.assertEqual(expected, settings[prefix + 'USERNAME'])
                    self.assertEqual('reader-only-' + name, settings[prefix + 'PASSWORD'])
                if name in tenant_dbs:
                    self.assertNotIn(prefix + 'USERNAME', grants['environment'])
                else:
                    self.assertEqual(expected, grants['environment'][prefix + 'USERNAME'])
