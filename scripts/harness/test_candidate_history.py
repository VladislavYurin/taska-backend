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
