import copy
import unittest
import uuid

import cutover_data as data


def identity():
    return str(uuid.uuid4())


def inventory():
    user, tenant, admin = identity(), identity(), identity()
    def row(kind, key, **values):
        return dict(kind=kind, id=key, version=1, test=True, **values)
    rows = [row('GLOBAL_ADMIN', admin, testOnly=False), row('CONFIG', identity()),
            row('users', user, role='USER'), row('tenants', tenant, owner=user),
            row('credentials', identity(), user=user), row('refresh_tokens', identity(), user=user),
            row('projects', identity(), tenant=tenant)]
    return {'records': rows}, {'users': [user], 'tenants': [tenant]}, identity()


class CutoverDataTest(unittest.TestCase):
    def test_scoped_cleanup_uses_only_exact_ordinary_ids(self):
        state, selected, ns = inventory()
        original = copy.deepcopy(state)
        result = data.selected_data(state, selected, ns)
        self.assertEqual({'credentials', 'refresh_tokens', 'projects', 'users', 'tenants'},
                         {r['kind'] for r in result['records']})
        self.assertEqual({'GLOBAL_ADMIN', 'CONFIG'}, {r['kind'] for r in result['protected']})
        self.assertEqual(original, state)
        state['records'].reverse()
        self.assertEqual(result, data.selected_data(state, selected, ns))
        self.assertNotIn('secret', str(result))

    def test_mismatch_refuses_whole_selection(self):
        for bad in ({'role': 'GLOBAL_ADMIN'}, {'test': False}, {'id': '*'}, {'version': -1}):
            state, selected, ns = inventory()
            state['records'][2].update(bad)
            with self.assertRaises(data.Unsafe):
                data.selected_data(state, selected, ns)
        state, selected, ns = inventory()
        selected['tenants'].append(data.fixtures(ns)[0]['id'])
        with self.assertRaises(data.Unsafe):
            data.selected_data(state, selected, ns)

    def test_idempotent_different_roles_and_templates(self):
        ns = identity()
        a, b = data.fixtures(ns)
        self.assertEqual('TENANT_ADMIN', a['members'][a['owner']])
        self.assertEqual('MEMBER', b['members'][a['owner']])
        self.assertNotEqual(a['plan'], b['plan'])
        self.assertNotEqual(a['templateCopy'], b['templateCopy'])
        self.assertEqual(data.seed_statements(ns), data.seed_statements(ns))
        sql = data.seed_statements(ns)['billing']
        for item in (a, b):
            self.assertLess(sql.index('Missing catalog plan for owned fixture ' + item['mode']),
                            sql.index("SELECT '" + item['id'] + "',id,to_jsonb(p)"))
        with self.assertRaises(data.Unsafe):
            data.seed_statements("';not-a-uuid")

    def test_every_native_changelog_has_a_runtime_scope(self):
        schemas = data.schema_manifest()
        self.assertEqual(set(data.DOMAINS), set(schemas))
        for service, metadata in schemas.items():
            self.assertTrue(metadata['tables'])
            self.assertIn('BEGIN READ ONLY', data.schema_probe(service, metadata['tables']))
        self.assertTrue({'tenant_deletions', 'tenant_exports', 'tenant_deletion_steps'} <= set(schemas['tenant']['tables']))
        self.assertTrue({'refunds', 'disputes', 'settlement_cases'} <= set(schemas['billing']['tables']))
        for service in ('workflow', 'notification'):
            self.assertIn('tenant_cleanup_receipts', schemas[service]['tables'])
        self.assertTrue(all(not metadata['pending'] for metadata in schemas.values()))
        self.assertIn('workflow_authorization_audit', schemas['workflow']['tables'])
