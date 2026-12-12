"""TAS-379. Verify trusted release receipts against one clean checkout. Never deploy."""
import argparse
import json
from pathlib import Path
import re
import stat
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
LIMIT = 128 * 1024
ENVIRONMENTS = ('isolated', 'stage', 'live-candidate')
REQUIRED = {
    'TAS-377': ('list', 'search', 'count', 'aggregate', 'runtimeRlsPool'),
    'auth': ('forgedPath', 'forgedHeader', 'forgedService', 'staleGrant', 'revokedGrant',
             'readAdminMutation', 'grantWithoutMfa'),
    'files': ('revokedDownload', 'revokedExport'),
    'jobs': ('workerScope', 'replay', 'outbox'),
    'TAS-378': ('grpc-common-lib.verify', 'billing-service.verify', 'notification-service.verify',
                'cleanStart', 'restore', 'latePaymentAfterRestore'),
    'provider': ('tampering', 'duplicates', 'reordered', 'unknown', 'timeout', 'refund', 'dispute'),
    'ui': ('TAS-287', 'TAS-292'),
    'cutover': ('dryRun', 'resume'),
    'restore': ('restoreAlongsideOtherTenant', 'lateEvents'),
    'policy': ('documents', 'commercial', 'retention', 'liveReadiness'),
}
SEVERITIES = ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW', 'INFO')


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate key')
        result[key] = value
    return result


def read_receipt(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > LIMIT:
        raise ValueError('invalid receipt')
    with path.open('rb') as stream:
        raw = stream.read(LIMIT + 1)
    if len(raw) > LIMIT:
        raise ValueError('oversized receipt')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=unique)


def validate(receipt, name, sha, environment):
    fields = {'sourceSHA', 'environment', 'check', 'status', 'checks'}
    if not isinstance(receipt, dict) or set(receipt) not in (fields, fields | {'findings'}):
        return 'INVALID', []
    if (not all(isinstance(receipt[k], str) for k in ('check', 'sourceSHA', 'environment', 'status'))
            or not isinstance(receipt['checks'], dict)
            or not all(isinstance(value, str) for value in receipt['checks'].values())):
        return 'INVALID', []
    if receipt['check'] != name:
        return 'INVALID', []
    if receipt['sourceSHA'] != sha:
        return 'SHA_MISMATCH', []
    if receipt['environment'] != environment:
        return 'ENVIRONMENT_MISMATCH', []
    cases = receipt['checks']
    if set(cases) != set(REQUIRED[name]):
        return 'INCOMPLETE', []
    findings = receipt.get('findings', [])
    if not isinstance(findings, list) or not all(isinstance(s, str) and s in SEVERITIES for s in findings):
        return 'INVALID', []
    # Report category and severity only. Never copy a receipt body or operator-supplied text.
    counts = [{'check': name, 'severity': s, 'count': findings.count(s)}
              for s in SEVERITIES if s in findings]
    if receipt['status'] != 'PASS' or any(v != 'PASS' for v in cases.values()):
        return 'FAIL', counts
    if 'CRITICAL' in findings or 'HIGH' in findings:
        return 'BLOCKING_FINDINGS', counts
    return 'PASS', counts


def evaluate(directory, sha, environment, clean):
    statuses, missing, findings = {}, [], []
    valid_sha = isinstance(sha, str) and re.fullmatch('[a-f0-9]{40}', sha)
    if not valid_sha or not clean:
        statuses['checkout'] = 'INVALID'
    if environment not in ENVIRONMENTS:
        statuses['environment'] = 'INVALID'
    try:
        # Distinguish a missing evidence store from a valid store awaiting individual receipts.
        if not stat.S_ISDIR(directory.lstat().st_mode):
            statuses['receipts'] = 'INVALID'
    except OSError:
        statuses['receipts'] = 'INVALID'
    for name in sorted(REQUIRED):
        if 'receipts' in statuses:
            statuses[name] = 'INVALID'
            continue
        try:
            receipt = read_receipt(directory / (name + '.json'))
            state, hits = validate(receipt, name, sha, environment)
            findings.extend(hits)
        except FileNotFoundError:
            state = 'MISSING'
        except (ValueError, RecursionError, OSError):
            state = 'INVALID'
        statuses[name] = state
        if state in ('MISSING', 'INCOMPLETE'):
            missing.append(name)
    return {'sourceSHA': sha if valid_sha else None,
            'environment': environment if environment in ENVIRONMENTS else None,
            'checks': statuses, 'missingEvidence': missing, 'findings': findings,
            'goNoGo': 'GO' if all(s == 'PASS' for s in statuses.values()) else 'NO_GO'}


def checkout():
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=ROOT, timeout=15, text=True,
                                       stderr=subprocess.DEVNULL).strip()
    try:
        return git('rev-parse', 'HEAD'), not git('status', '--porcelain')
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return '', False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--receipts', type=Path, required=True)
    parser.add_argument('--environment', choices=ENVIRONMENTS, required=True)
    args = parser.parse_args()
    sha, clean = checkout()
    report = evaluate(args.receipts, sha, args.environment, clean)
    if checkout() != (sha, True):
        report['checks']['checkout'] = 'INVALID'
        report['goNoGo'] = 'NO_GO'
    print(json.dumps(report, sort_keys=True))
    return 0 if report['goNoGo'] == 'GO' else 1


if __name__ == '__main__':
    sys.exit(main())
