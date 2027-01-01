"""Регрессия реального административного сценария при уменьшении TTL квитанции."""
import unittest
from unittest.mock import Mock, patch

import e2e as e
import global_admin_access_e2e as g


class ReachedTenantRead(Exception):
    pass


class AdminClient:
    def __init__(self, replay_ttl, changed_token=False):
        first = {'sessionId': 'owned-session', 'tenantId': 'owned-tenant',
                 'administrative': True, 'accessToken': 'owned-access',
                 'refreshToken': 'owned-refresh', 'expiresIn': 300}
        replayed = dict(first, expiresIn=replay_ttl)
        if changed_token:
            replayed['accessToken'] = 'another-owned-access'
        self.receipts = iter([first, replayed])

    def expect(self, method, path, status, *args):
        response = Mock()
        if method == 'GET' and path.startswith('/api/v1/admin/tenants'):
            response.json.return_value = {'items': [{'id': 'owned-tenant'}], 'nextCursor': 'owned'}
        elif method == 'POST' and path == '/api/v1/auth/tenant-sessions':
            response.json.return_value = next(self.receipts)
        else:
            raise AssertionError('Неожиданный вызов сценария')
        return response


class GlobalAdminRuntimeTest(unittest.TestCase):
    def run_until_tenant_read(self, replay_ttl, changed_token=False):
        local = g.GlobalAdminAccessLocal.__new__(g.GlobalAdminAccessLocal)
        local.state = {'origin': 'http://owned.invalid'}
        local.seed = Mock(return_value=('owned-user', [('owned-tenant', Mock()), ('foreign', Mock())]))
        local.sql = Mock(return_value='')
        local.user = Mock(return_value='owned-admin')
        local.web_client = Mock(side_effect=[Mock(), AdminClient(replay_ttl, changed_token), Mock()])
        current = Mock()
        current.expect.side_effect = ReachedTenantRead()
        def ready(client, path, expected):
            if path.endswith(('/members', '/capabilities', '/quotas', '/billing/entitlement')):
                # Эти чтения требуют подготовленных подписок и workflow обеих компаний.
                for database in ('billing_db', 'workflow_db'):
                    self.assertEqual(2, sum(c.args[0] == database for c in local.sql.call_args_list))
            return 1
        with patch.object(g.t, 'wait_protected_read', side_effect=ready), \
                patch.object(g.e, 'Http', return_value=current):
            local.scenarios()

    def test_decreased_remaining_ttl_preserves_the_original_receipt(self):
        with self.assertRaises(ReachedTenantRead):
            self.run_until_tenant_read(299)

    def test_increased_ttl_is_still_rejected(self):
        with self.assertRaises(e.Failure):
            self.run_until_tenant_read(301)

    def test_changed_token_is_still_rejected(self):
        with self.assertRaises(e.Failure):
            self.run_until_tenant_read(299, changed_token=True)


if __name__ == '__main__':
    unittest.main()
