"""Cross-branch histories must remain ordered, unique and byte-for-byte compatible."""
import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    'verify_backend_candidate', Path(__file__).resolve().parents[1] / 'verify_backend_candidate.py')
candidate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(candidate)


def history(*ids):
    return json.dumps({'databaseChangeLog': [
        {'changeSet': {'id': name, 'author': 'taska', 'changes': [{'sqlFile': {'path': name + '.sql'}}]}}
        for name in ids]})


class CandidateHistoryTest(unittest.TestCase):
    def test_interleaving_preserves_both_sources(self):
        combined = history('base', 'exports', 'activity', 'queue')
        candidate.compare_history('tenant', history('base', 'exports', 'queue'), combined)
        candidate.compare_history('tenant', history('base', 'activity'), combined)

    def test_reorder_omission_duplicate_and_sql_replacement_fail(self):
        original = history('base', 'exports', 'queue')
        for bad in (history('base', 'queue', 'exports'), history('base', 'queue'),
                    history('base', 'exports', 'queue', 'queue'), original.replace('exports.sql', 'other.sql')):
            with self.subTest(history=bad):
                with self.assertRaises(ValueError):
                    candidate.compare_history('tenant', original, bad)

    def test_rest_operation_cannot_be_duplicated_moved_or_lost(self):
        def spec(name, method='get'):
            return {method: {'operationId': name}}
        before = candidate.operations({'paths': {'/tenant': spec('tenant')}})
        with self.assertRaises(ValueError):
            candidate.operations({'paths': {'/tenant': spec('tenant'), '/other': spec('tenant')}})
        for changed in ({}, {'/other': spec('tenant')}, {'/tenant': spec('tenant', 'post')}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                candidate.check_catalog('rest', candidate.operations({'paths': changed}), before)

    def test_rpc_must_preserve_source_policy_and_audience(self):
        route = dict(rpc='Tenant/Read', audience='tenant-service', tenantRequired=True)
        previous = candidate.policies(json.dumps({'routes': [route]}))
        with self.assertRaises(ValueError):
            candidate.policies(json.dumps({'routes': [route, route]}))
        for changed in (dict(route, tenantRequired=False), dict(route, audience='other')):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                candidate.check_catalog('rpc', {route['rpc']: changed}, previous)
