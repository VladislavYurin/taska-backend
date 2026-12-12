import copy
import unittest
from unittest.mock import patch

from cutover_data import Unsafe, digest, fixtures
from cutover_resources import ASYNC, PHASES, STOP_ORDER, S3Versions, accepts, apply_step, object_key, plan
from test_cutover_data import identity, inventory


def resources():
    state, selectors, namespace = inventory()
    tenant, project = selectors['tenants'][0], state['records'][-1]['id']
    state.update(stopped=dict.fromkeys(STOP_ORDER, True), generation=7, retired={}, blockedEventIds=[], inbox=[],
                 buckets=['owned-bucket'], legacyObjectRefs=[], tenantGenerations={tenant: 7}, resources=[])

    def obj(owner):
        issue, upload = identity(), identity()
        return dict(kind='object', id=identity(), tenant=owner, project=project, generation=7, version=1, test=True,
                    issue=issue, upload=upload, part='final', bucket='owned-bucket', checksum='a' * 64,
                    key=object_key(owner, project, issue, upload, 'final'), objectVersion=identity())

    state['resources'].append(obj(tenant))
    for n, kind in enumerate(ASYNC):
        row = dict(kind=kind, id=identity(), generation=7, version=1, tenant=tenant, test=True, status='PENDING')
        if kind in ('kafka', 'dlt'):
            row.update(topic='shared', partition=0, offset=n, eventId=identity())
        state['resources'].append(row)
    for item in fixtures(namespace):
        state['resources'].append(obj(item['id']))
    return state, selectors, namespace


class ResourceTest(unittest.TestCase):
    def test_scoped_plan_and_repeated_apply(self):
        state, selected, ns = resources()
        original = copy.deepcopy(state)
        manifest = plan(state, selected, ns)
        self.assertEqual(original, state)
        self.assertEqual(6, len(manifest['resources']))
        deleted = []
        for phase in PHASES * 2:
            state = apply_step(state, manifest, phase, digest(manifest), deleted.append)
        self.assertEqual(1, len(deleted))
        self.assertEqual(original['resources'][0]['key'], deleted[0]['key'])
        self.assertEqual(original['resources'][-2:], state['resources'][-2:])
        self.assertEqual(original['records'], state['records'])
        self.assertEqual([ASYNC[r['kind']] for r in state['resources'][:-2]],
                         [r['status'] for r in state['resources'][:-2]])
        state['stopped']['consumers'] = False
        for tenant in manifest['newTenants']:
            event = dict(tenantId=tenant, eventId=identity(), schemaVersion=2)
            self.assertTrue(accepts(state, event, 8))
            self.assertFalse(accepts(state, event, 7))
            self.assertFalse(accepts(state, dict(event, schemaVersion=1), 8))
            self.assertFalse(accepts(state, dict(event, tenantId=None), 8))
            self.assertFalse(accepts(state, dict(event, tenantId=selected['tenants'][0]), 8))
            for retired in state['blockedEventIds']:
                self.assertFalse(accepts(state, dict(event, eventId=retired), 8))
            state['inbox'].append([tenant, event['eventId']])
            self.assertFalse(accepts(state, event, 8))

    def test_ownership_generation_and_order(self):
        for extra in ({'key': '*'}, {'objectVersion': 'null'}, {'bucket': 'public'},
                      {'generation': 1}, {'project': identity()}, {'test': False}):
            state, selected, ns = resources()
            state['resources'][0].update(extra)
            with self.assertRaises(Unsafe):
                plan(state, selected, ns)
        state, selected, ns = resources()
        manifest = plan(state, selected, ns)
        for phase in ('objects', 'asynchronous'):
            with self.assertRaises(Unsafe):
                apply_step(state, manifest, phase, digest(manifest))
        for stop in STOP_ORDER:
            active = copy.deepcopy(state)
            active['stopped'][stop] = False
            with self.assertRaises(Unsafe):
                apply_step(active, manifest, 'fence', digest(manifest))

    def test_legacy_requires_exact_digest_and_no_other_claims(self):
        state, selected, ns = resources()
        obj = state['resources'][0]
        obj.update(legacy=True, key='old/project/file')
        with self.assertRaises(Unsafe):
            plan(state, selected, ns)
        state['legacyObjectRefs'].append(digest([obj['bucket'], obj['key'], obj['objectVersion']]))
        self.assertEqual(6, len(plan(state, selected, ns)['resources']))
        state['resources'][-1].update(key=obj['key'], objectVersion=obj['objectVersion'])
        with self.assertRaises(Unsafe):
            plan(state, selected, ns)

    def test_s3_refuses_changed_version_before_deletion(self):
        state, selected, ns = resources()
        item = next(i for i in plan(state, selected, ns)['resources'] if i['kind'] == 'object')
        client = S3Versions('123456789012')
        with patch.object(client, '_invoke', return_value={'VersionId': 'other'}) as invoke:
            with self.assertRaises(Unsafe):
                client.remove(item)
            invoke.assert_called_once_with('head-object', item)
