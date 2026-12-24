"""Поколение собственной web-фикстуры совпадает в БД и подписываемых claims."""
import base64
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import e2e as e
from tenant_rename_e2e import TenantRenameLocal


class OwnedWebGenerationTest(unittest.TestCase):
    def test_default_and_new_generation_bind_session_and_claims(self):
        for generation in (1, 2):
            with self.subTest(generation=generation), TemporaryDirectory() as folder:
                sql = []
                fixture = SimpleNamespace(material=Path(folder), root=Path(folder),
                    state={'origin': 'http://owned.invalid'}, sql=lambda db, query: sql.append(query))

                def sign(*args):
                    Path(args[-1]).write_bytes(b'owned-test-signature')

                fixture.command = sign
                kwargs = {} if generation == 1 else {'generation': generation}
                client = TenantRenameLocal.web_client(fixture, '11111111-1111-4111-8111-111111111111',
                    assurance='ADMIN_EMAIL_MFA', **kwargs)
                payload = client.token.split('.')[1]
                claims = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))
                self.assertEqual(str(generation), claims['account_generation'])
                self.assertEqual('WEB_GLOBAL', claims['kind'])
                self.assertIn("'ADMIN_EMAIL_MFA',%d," % generation, sql[0])
                self.assertIn(claims['sid'], sql[0])

    def test_invalid_generation_never_writes_or_signs(self):
        for generation in (0, -1, True, '2'):
            with self.subTest(generation=generation), self.assertRaises(e.Failure):
                TenantRenameLocal.web_client(SimpleNamespace(), 'owned', generation=generation)


if __name__ == '__main__':
    unittest.main()
