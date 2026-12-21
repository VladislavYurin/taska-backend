"""Classic inbox acceptance regressions on an owned in-memory HTTP boundary."""
import copy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
import uuid

import e2e as e


class InboxFixture:
    def __init__(self, fault=None):
        self.fault = fault
        self.actors = {role: {'id': str(uuid.uuid4()), 'token': role} for role in ('M', 'O')}
        self.fixture = {'unreadIds': [str(uuid.uuid4()) for _ in range(41)],
                        'readId': str(uuid.uuid4()), 'otherIds': [str(uuid.uuid4()) for _ in range(3)]}
        self.rows = {}
        for role, ids in (('M', [*self.fixture['unreadIds'], self.fixture['readId']]),
                          ('O', self.fixture['otherIds'])):
            self.rows[role] = [dict(id=identifier, notificationType='ISSUE_ASSIGNED', title='Fixture', body='Body',
                createdAt='2026-01-01T00:00:%02dZ' % (len(ids) - index), sourceEventId=str(uuid.uuid4()),
                readAt='2026-01-02T00:00:00Z' if index == len(ids) - 1 else None)
                for index, identifier in enumerate(ids)]
        self.calls = []
        self.patch_count = 0
        self.bulk_count = 0
        if fault in ('fraction-five', 'fraction-nine'):
            precision = 5 if fault == 'fraction-five' else 9
            for rows in self.rows.values():
                for item in rows:
                    item['createdAt'] = item['createdAt'].replace('Z', '.' + '1' * precision + 'Z')
                    if item['readAt']:
                        item['readAt'] = item['readAt'].replace('Z', '.' + '0' * precision + 'Z')

    def request(self, http, method, path, body=None, headers=None):
        role = http.token
        route = urlsplit(path)
        query = parse_qs(route.query)
        self.calls.append((role, method, path))
        http.operations.add(method + ' ' + route.path)
        http.request_ids.append(str(uuid.uuid4()))
        if method == 'GET':
            if self.fault == 'late-blocked' and self.patch_count:
                raise e.Blocked('Fixture transport unavailable')
            rows = self.rows[role]
            count = sum(item['readAt'] is None for item in rows)
            if query.get('unreadOnly') == ['true'] and self.fault != 'ignore-filter':
                rows = [item for item in rows if item['readAt'] is None]
            offset = int(query.get('offset', ['0'])[0])
            size = int(query.get('pageSize', ['20'])[0])
            if self.fault == 'wrong-offset' and offset:
                offset -= 1
            items = copy.deepcopy(rows[offset:offset + size])
            value = {'items': items, 'unreadCount': count}
            if self.fault == 'page-count':
                value['unreadCount'] = len(items)
            elif self.fault == 'bool-count' and count == 0:
                value['unreadCount'] = False
            elif self.fault == 'duplicate-page' and len(items) > 1:
                value['items'][1] = copy.deepcopy(items[0])
            elif self.fault == 'null-seed-read' and role == 'M':
                for item in items:
                    if item['id'] == self.fixture['readId']:
                        item['readAt'] = None
            elif self.fault == 'missing-count':
                del value['unreadCount']
            elif self.fault == 'items-null':
                value['items'] = None
            elif self.fault == 'item-type' and items:
                value['items'][0] = 123
            elif self.fault == 'missing-id' and items:
                del value['items'][0]['id']
            elif self.fault == 'timestamp-type' and items:
                value['items'][0]['readAt'] = 123
            elif self.fault == 'json-null':
                value = None
            elif self.fault == 'bad-json':
                return e.Response(200, {}, b'{"private":"SENTINEL-PRIVATE"')
            return e.Response(200, {}, json.dumps(value).encode())
        if method == 'PATCH':
            item_id = route.path.split('/')[-2]
            found = next((item for item in self.rows[role] if item['id'] == item_id), None)
            if found is None:
                if self.fault == 'foreign-patch-mutates':
                    self.rows['M'][0]['readAt'] = '2026-01-03T00:00:00Z'
                return e.Response(404, {}, b'{}')
            self.patch_count += 1
            if found['readAt'] is None or self.fault == 'patch-repeat-mutates':
                found['readAt'] = '2026-01-03T00:00:%02dZ' % self.patch_count
                if self.fault in ('fraction-five', 'fraction-nine'):
                    found['readAt'] = found['readAt'].replace('Z', '.123456789Z' if self.fault == 'fraction-nine' else '.12345Z')
            return e.Response(200, {}, json.dumps(found).encode())
        if method == 'POST' and route.path.endswith('/read-all'):
            self.bulk_count += 1
            count = 0
            for item in self.rows[role]:
                if item['readAt'] is None:
                    item['readAt'] = '2026-01-04T00:00:00Z'
                    count += 1
            if self.fault == 'bulk-old-read-mutates':
                self.rows['M'][-1]['readAt'] = '2026-01-05T00:00:00Z'
            elif self.fault == 'bulk-repeat-mutates' and self.bulk_count == 2:
                self.rows['M'][1]['readAt'] = '2026-01-06T00:00:00Z'
            elif self.fault == 'bulk-foreign-mutates':
                self.rows['O'][0]['readAt'] = '2026-01-05T00:00:00Z'
            value = {'updatedCount': count}
            if self.fault == 'bulk-count':
                value['updatedCount'] = count + 1
            elif self.fault == 'bulk-repeat-bool' and self.bulk_count == 2:
                value['updatedCount'] = False
            elif self.fault == 'bulk-missing-count':
                value = {}
            return e.Response(200, {}, json.dumps(value).encode())
        raise AssertionError('Unexpected fixture request')


class InboxE2ETest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()

    def run_fixture(self, fault=None, scenarios=None):
        fixture = InboxFixture(fault)
        args = SimpleNamespace(command='e2e', tier='local', scenario=scenarios or ['E2E-24'],
                               run_id=uuid.uuid4().hex[:16], config=None)
        def provision(local):
            local.state.update(origin='http://fixture.invalid', composeProject=local.project,
                               actors={role: actor['id'] for role, actor in fixture.actors.items()})
            return fixture.actors
        def cleanup(local):
            local.state.update(cleanupStatus='PASS', resources=[], pendingWrites=[])
            local.store.save(local.state)
        with patch.object(e, 'catalog', return_value=dict.fromkeys(args.scenario, 'Fixture')), \
                patch.object(e, 'source', return_value={'sourceHead': 'fixture', 'sourceTree': 'fixture', 'dirty': False}), \
                patch.object(e.Local, 'provision', autospec=True, side_effect=provision), \
                patch.object(e.Local, 'seed_notifications', return_value=fixture.fixture), \
                patch.object(e.Local, 'revisions', return_value={'database': 'immutable'}), \
                patch.object(e.Local, 'cleanup', autospec=True, side_effect=cleanup) as cleaned, \
                patch.object(e.Http, 'request', autospec=True, side_effect=fixture.request):
            report, code = e.handle(args, self.root)
        cleaned.assert_called_once()
        self.assertEqual(report['cleanupStatus'], 'PASS')
        self.assertEqual(report['pendingWrites'], 0)
        self.assertEqual(report['remainingOwnedResources'], [])
        saved = json.loads((self.root / 'target/harness-e2e' / args.run_id / 'report.json').read_text())
        self.assertEqual(saved, report)
        self.assertNotIn('SENTINEL-PRIVATE', json.dumps(saved))
        return fixture, report, code

    def test_local_step_four_preserves_state_and_reports_partial(self):
        fixture, report, code = self.run_fixture()
        self.assertEqual(code, 4)
        result = report['results'][0]
        self.assertEqual(result['status'], 'PARTIAL')
        self.assertGreater(result['testCount'], 0)
        self.assertEqual(report['coverage']['fullyPassedScenarios'], 0)
        self.assertIn('delivery', result['reason'])
        self.assertEqual(sum(method == 'POST' for _, method, _ in fixture.calls), 2)
        self.assertEqual(sum(method == 'PATCH' for _, method, _ in fixture.calls), 3)
        self.assertEqual([path for role, method, path in fixture.calls if role == 'M' and method == 'GET'
                          and '?pageSize=20' in path],
                         ['/api/v1/notifications?pageSize=20&offset=' + str(offset) for offset in (0, 20, 40, 42)])

    def test_corrupted_counts_pagination_and_state_are_failures_with_cleanup(self):
        for fault in ('page-count', 'bool-count', 'wrong-offset', 'duplicate-page', 'ignore-filter',
                      'foreign-patch-mutates', 'patch-repeat-mutates', 'bulk-count', 'bulk-repeat-bool',
                      'bulk-old-read-mutates', 'bulk-repeat-mutates', 'bulk-foreign-mutates'):
            with self.subTest(fault=fault):
                _, report, code = self.run_fixture(fault)
                self.assertEqual(code, 1)
                self.assertEqual(report['results'][0]['status'], 'FAIL')

    def test_fractional_timestamp_strings_preserve_all_precision(self):
        for fault in ('fraction-five', 'fraction-nine'):
            with self.subTest(fault=fault):
                _, report, code = self.run_fixture(fault)
                self.assertEqual(code, 4)
                self.assertEqual(report['results'][0]['status'], 'PARTIAL')

    def test_malformed_schema_and_null_seed_timestamp_fail_with_sanitized_report(self):
        for fault in ('bad-json', 'json-null', 'missing-count', 'items-null', 'item-type', 'missing-id',
                      'timestamp-type', 'null-seed-read', 'bulk-missing-count'):
            with self.subTest(fault=fault):
                _, report, code = self.run_fixture(fault)
                self.assertEqual(code, 1)
                self.assertEqual(report['status'], 'FAIL')
                self.assertGreater(report['results'][0]['testCount'], 0)
        _, report, _ = self.run_fixture('null-seed-read')
        self.assertIn('no readAt', report['results'][0]['reason'])

    def test_late_blocked_keeps_completed_assertion_count(self):
        _, report, code = self.run_fixture('late-blocked')
        self.assertEqual(code, 3)
        self.assertEqual(report['results'][0]['status'], 'BLOCKED')
        self.assertGreater(report['results'][0]['testCount'], 0)

    def test_mixed_local_selection_keeps_incompatible_project_blocked(self):
        _, report, code = self.run_fixture(scenarios=['E2E-24', 'E2E-08'])
        self.assertEqual(code, 3)
        results = {result['scenarioId']: result for result in report['results'] if 'scenarioId' in result}
        self.assertEqual(results['E2E-24']['status'], 'PARTIAL')
        self.assertEqual(results['E2E-08']['status'], 'BLOCKED')
        self.assertEqual(results['E2E-08']['testCount'], 0)

    def test_stage_step_four_stays_manual_without_provision_seed_or_http(self):
        args = SimpleNamespace(command='e2e', tier='stage', scenario=['E2E-24'], run_id='a' * 16, config='approved.json')
        config = {'environmentId': 'approved-stage', 'origin': 'https://fixture.invalid',
                  'actors': {'A': {'id': str(uuid.uuid4())}}}
        with patch.object(e, 'catalog', return_value={'E2E-24': 'Inbox'}), \
                patch.object(e, 'source', return_value={}), \
                patch.object(e, 'load_config', return_value=config), \
                patch.object(e.Local, 'provision') as provision, \
                patch.object(e.Local, 'seed_notifications') as seed, \
                patch.object(e, 'stage_clients') as clients, \
                patch.object(e.Http, 'request') as request:
            report, code = e.handle(args, self.root)
        for call in (provision, seed, clients, request):
            call.assert_not_called()
        self.assertEqual(code, 3)
        self.assertEqual(report['results'][0]['checkId'], 'E2E-24.manual')
        self.assertEqual(report['results'][0]['testCount'], 0)
        self.assertEqual(report['coverage']['httpOperations'], [])

    def test_seed_refuses_missing_ownership_and_uses_only_owned_database(self):
        store = e.StateStore(self.root)
        state = store.create('a' * 16, 'local', 'isolated-compose', '')
        fixture = InboxFixture()
        state['actors'] = {role: actor['id'] for role, actor in fixture.actors.items()}
        local = e.Local(self.root, store, state)
        state['composeProject'] = local.project
        for revisions in ({}, {'api-gateway': 'immutable'}):
            with self.subTest(revisions=revisions), patch.object(local, 'revisions', return_value=revisions), \
                    patch.object(local, 'compose') as compose:
                with self.assertRaises(e.Invalid):
                    local.seed_notifications(fixture.actors)
                compose.assert_not_called()
        with patch.object(local, 'revisions', side_effect=e.Invalid('Foreign ownership')), \
                patch.object(local, 'compose') as compose:
            with self.assertRaises(e.Invalid):
                local.seed_notifications(fixture.actors)
            compose.assert_not_called()
        with patch.object(local, 'revisions', return_value={'database': 'immutable'}) as revisions, \
                patch.object(local, 'compose') as compose:
            seeded = local.seed_notifications(fixture.actors)
        revisions.assert_called_once()
        self.assertEqual(len(seeded['unreadIds']), 41)
        self.assertEqual(len(seeded['otherIds']), 3)
        self.assertEqual(compose.call_args.args,
                         ('exec', '-T', 'database', 'psql', '-U', 'taska', '-d', 'notification_db', '-v', 'ON_ERROR_STOP=1'))
        sql = compose.call_args.kwargs['input_text']
        self.assertTrue(sql.startswith('BEGIN;'))
        self.assertTrue(sql.endswith('COMMIT;'))
        self.assertIn('must have empty inboxes', sql)
        for field, value in (('tier', 'stage'), ('environment', 'shared'), ('composeProject', 'foreign'),
                             ('actors', {'M': str(uuid.uuid4()), 'O': fixture.actors['O']['id']})):
            previous = state[field]
            with self.subTest(field=field), patch.object(local, 'compose') as compose, \
                    patch.object(local, 'revisions') as revisions:
                state[field] = value
                with self.assertRaises(e.Invalid):
                    local.seed_notifications(fixture.actors)
                compose.assert_not_called()
                revisions.assert_not_called()
            state[field] = previous
