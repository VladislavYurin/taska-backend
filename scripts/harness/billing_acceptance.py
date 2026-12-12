"""TAS-378. Run the required payment fixtures on one clean checkout and emit safe JSON."""
import argparse
from contextlib import contextmanager
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

import cutover
import restore
from cutover_data import fixtures, schema_manifest

SPEC = importlib.util.spec_from_file_location('taska_gate', Path(__file__).resolve().parents[1] / 'harness.py')
h = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(h)


def acceptance_modules(root, manifest):
    groups = json.loads((root / 'scripts/harness/tenant_isolation.json').read_text())
    expected = set(groups['billing']['suites'])
    seen = set()
    modules = []
    late_case = 'latePaymentAfterDeletionNeverReopensCoverageOrChangesTheNeighbor'
    for check in manifest['checks']:
        cases = (check.get('reports') or {}).get('requiredCases', {})
        if (check['id'] == 'billing-service.verify'
                and late_case not in cases.get('PaymentSettlementIntegrationTest', [])):
            raise h.Invalid('Missing late payment assertion')
        present = expected.intersection(cases)
        if present:
            modules.append(check['id'])
            seen.update(present)
    if expected != seen or set(modules) != {
            'grpc-common-lib.verify', 'billing-service.verify', 'notification-service.verify'}:
        raise h.Invalid('Missing billing acceptance checks')
    return modules


def drill(root, script):
    run = subprocess.run([sys.executable, '-B', str(root / 'scripts/harness' / script)],
                         cwd=root, capture_output=True, timeout=600, check=True)
    return json.loads(run.stdout)


def valid_drill(receipt):
    return isinstance(receipt, dict) and receipt.get('status') == receipt.get('cleanup') == 'PASS'


def clean_evidence(root, sha):
    start = drill(root, 'clean_start_e2e.py')
    if not valid_drill(start) or start.get('sha') != sha or start.get('fixturesApplied') != 2:
        return False
    if start.get('tenantTables') != {k: len(v['tables']) for k, v in schema_manifest().items()}:
        return False
    cut = drill(root, 'cutover_drill.py')
    return (valid_drill(cut) and cut.get('sourceSha') == sha and cut.get('lab') is True
            and cut.get('nextSafeAction') == 'COMPLETE' and cut.get('failures') == []
            and [step.get('name') for step in cut.get('steps', []) if step.get('status') == 'PASS']
            == list(cutover.PHASES) and len(cut['steps']) == len(cutover.PHASES))


def restore_evidence(receipt, sha, run_id):
    tenant, neighbor = fixtures(run_id)
    return (valid_drill(receipt) and receipt.get('sha') == sha and receipt.get('operationId') == run_id
            and receipt.get('targetTenant') == tenant['id'] and receipt.get('neighborTenant') == neighbor['id']
            and [step.get('name') for step in receipt.get('steps', [])] == list(restore.PHASES)
            and receipt.get('neighborBefore') and receipt['neighborBefore'] == receipt.get('neighborAfter')
            and receipt.get('identitiesBefore') and receipt['identitiesBefore'] == receipt.get('identitiesAfter')
            and all(re.fullmatch('[a-f0-9]{64}', receipt.get(key, ''))
                    for key in ('manifestHash', 'publishedHash')))


@contextmanager
def shared_fixtures(sha, run_id):
    tenant, neighbor = fixtures(run_id)
    values = {'TASKA_BILLING_DRILL': run_id, 'TASKA_BILLING_SHA': sha,
              'TASKA_BILLING_DRILL_A': tenant['id'], 'TASKA_BILLING_DRILL_B': neighbor['id']}
    previous = {k: os.environ.pop(k) for k in values if k in os.environ}
    try:
        if sha:
            os.environ.update(values)
        yield
    finally:
        for name in values:
            os.environ.pop(name, None)
        os.environ.update(previous)


def execute(local=False):
    root = h.ROOT
    sha = h.git(root, 'rev-parse', 'HEAD').strip()
    if h.git(root, 'status', '--porcelain'):
        raise h.Invalid('Clean checkout required')
    manifest = h.load_manifest(root)
    checks = acceptance_modules(root, manifest)
    summary = {}
    report = {'sourceSHA': sha, 'environment': 'isolated', 'check': 'TAS-378',
              'status': 'FAIL', 'checks': summary}
    operation = str(uuid.uuid4())
    receipt = root / 'billing-service/target' / ('billing-restore-' + operation + '.json')
    if not local:
        summary.update(cleanStart='FAIL', restore='BLOCKED', latePaymentAfterRestore='BLOCKED')
        if not clean_evidence(root, sha) or receipt.exists() or receipt.is_symlink():
            return report
        summary['cleanStart'] = 'PASS'
    with shared_fixtures(None if local else sha, operation):
        results = h.run_checks(root, manifest, checks)
    summary.update({item['checkId']: item['status'] for item in results})
    if (not all(summary.get(key) == 'PASS' for key in checks) or h.combined(results) != 0
            or h.git(root, 'rev-parse', 'HEAD').strip() != sha or h.git(root, 'status', '--porcelain')):
        return report
    if local:
        report['status'] = 'LOCAL_PASS'
        return report
    if (not receipt.is_file() or receipt.is_symlink() or receipt.stat().st_size > 65536
            or not restore_evidence(json.loads(receipt.read_bytes()), sha, operation)):
        return report
    summary.update(restore='PASS', latePaymentAfterRestore='PASS')
    report['status'] = 'PASS'
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--local-only', action='store_true', help='Run modules only, never issue a full PASS')
    args = parser.parse_args()
    try:
        report = execute(local=args.local_only)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        report = {'check': 'TAS-378', 'status': 'FAIL'}
    print(json.dumps(report, sort_keys=True))
    sys.exit(0 if report['status'] in {'PASS', 'LOCAL_PASS'} else 1)
