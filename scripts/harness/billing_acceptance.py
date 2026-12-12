"""TAS-378. Run the required payment fixtures on one clean checkout and emit safe JSON."""
import importlib.util
import json
from pathlib import Path
import sys

SPEC = importlib.util.spec_from_file_location('taska_gate', Path(__file__).resolve().parents[1] / 'harness.py')
h = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(h)


def acceptance_modules(root, manifest):
    groups = json.loads((root / 'scripts/harness/tenant_isolation.json').read_text())
    expected = set(groups['billing']['suites'])
    seen = set()
    modules = []
    for check in manifest['checks']:
        cases = (check.get('reports') or {}).get('requiredCases', {})
        present = expected.intersection(cases)
        if present:
            modules.append(check['id'])
            seen.update(present)
    if expected != seen or not {'billing-service.verify', 'notification-service.verify'} <= set(modules):
        raise h.Invalid('Missing billing acceptance checks')
    return modules


def execute():
    root = h.ROOT
    sha = h.git(root, 'rev-parse', 'HEAD').strip()
    if h.git(root, 'status', '--porcelain'):
        raise h.Invalid('Clean checkout required')
    manifest = h.load_manifest(root)
    checks = acceptance_modules(root, manifest)
    results = h.run_checks(root, manifest, checks)
    summary = {item['checkId']: item['status'] for item in results}
    complete = (all(summary.get(key) == 'PASS' for key in checks)
                and h.combined(results) == 0
                and h.git(root, 'rev-parse', 'HEAD').strip() == sha
                and not h.git(root, 'status', '--porcelain'))
    return {'sourceSHA': sha, 'environment': 'isolated', 'check': 'TAS-378',
            'status': 'PASS' if complete else 'FAIL', 'checks': summary}


if __name__ == '__main__':
    try:
        report = execute()
    except (OSError, ValueError, KeyError, TypeError):
        report = {'check': 'TAS-378', 'status': 'FAIL'}
    print(json.dumps(report, sort_keys=True))
    sys.exit(0 if report['status'] == 'PASS' else 1)
