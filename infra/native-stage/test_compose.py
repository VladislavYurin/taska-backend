"""Merged configuration only. No live .env, services, ports, credentials or Docker daemon."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent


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
            (Path(temp) / '.env').write_text((root / '.env.docker.example').read_text() + '\n'
                                             + ''.join(k + '=' + v + '\n' for k, v in values.items()))
            env = {k: os.environ[k] for k in ('PATH', 'HOME')}
            result = subprocess.run(args + ['config', '--format', 'json'], cwd=temp, env=env,
                                    text=True, capture_output=True, check=True)
            services = json.loads(result.stdout)['services']
            for name in ('issue', 'project', 'workflow', 'notification'):
                app = services[name + '-service']['environment']
                self.assertFalse(set(app) & {'POSTGRES_USER', 'POSTGRES_PASSWORD', 'UNRELATED_SECRET'})
                self.assertNotIn('operator-only', app.values())
                self.assertEqual('taska_' + name + '_app', app[name.upper() + '_SPRING_R2DBC_USERNAME'])
                self.assertTrue(app[name.upper() + '_SPRING_LIQUIBASE_URL'])
                self.assertEqual('operator-only', services[name + '-db']['environment']['POSTGRES_PASSWORD'])
            self.assertEqual('smtp.fixture', services['notification-service']['environment']['NOTIFICATION_MAIL_HOST'])
            self.assertEqual('fixture:9092', services['issue-service']['environment']['KAFKA_BOOTSTRAP_SERVERS'])
            self.assertEqual('true', services['billing-service']['environment']['TASKA_BILLING_FREE_ONLY'])
            roles = services['admin-ro-roles']
            self.assertEqual(6, len(roles['depends_on']))
            self.assertEqual(20, len(roles['environment']))
            self.assertNotIn('admin-service', roles['depends_on'])
