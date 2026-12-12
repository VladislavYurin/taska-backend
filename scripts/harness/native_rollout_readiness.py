"""TAS-561. Offline review of an operator-signed bundle, never a deployment command."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import urlsplit
import uuid

OVERLAY = Path(__file__).resolve().parents[2] / 'docker-compose.native.stage.json'
REQUIRED = (
    'inventory', 'backup_restore', 'native_schemas', 'account_migration', 'trust_mtls',
    'web_session_328', 'admin_mfa_481', 'admin_ui_510', 'free_identity',
    'free_hsm_history', 'free_purpose', 'billing_catalog', 'invitations_335_336_339',
    'smtp_allowlist', 'oauth_copy_0003', 'oauth_bridge_connect', 'pat_reissue', 'mcp_mtls',
    'rollback_rehearsal', 'ui_coordination_537')
POST = ('maintenance', 'oauth_0003_applied', 'cutover_verified', 'jwt_pat_revoked',
        'web_mfa_verified', 'invitation_accepted', 'free_once', 'companies_flag',
        'two_company_isolation', 'oauth_consent', 'rollback_fence')
FIELDS = {'schema', 'target', 'phase', 'backend', 'frontend', 'overlay', 'windowStart',
          'windowEnd', 'oauthCopySeconds', 'connect', 'freeApprovedAt', 'freeValidUntil',
          'freeActive', 'freeMatching', 'freePersisted', 'receipts'}


class Blocked(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise Blocked(reason)


def strict_pairs(pairs):
    values = {}
    for key, value in pairs:
        require(key not in values, 'duplicate_field')
        values[key] = value
    return values


def timestamp(text):
    require(isinstance(text, str) and re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ', text),
            'invalid_timestamp')
    return datetime.strptime(text, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)


def digest(value, size=64):
    return isinstance(value, str) and bool(re.fullmatch('[a-f0-9]{%s}' % size, value)) and len(set(value)) > 1


def versions(values):
    require(isinstance(values, list) and len(values) <= 32
            and all(type(v) is int and 1 <= v <= 999999999 for v in values)
            and len(values) == len(set(values)), 'free_key_history')
    return set(values)


def verify(data, expected_backend, expected_frontend, expected_origin, phase, now):
    require(isinstance(data, dict) and set(data) == FIELDS and data['schema'] == 'TASKA_NATIVE_1'
            and data['target'] == 'taska-shared' and data['phase'] == phase, 'wrong_scope')
    require(digest(expected_backend, 40) and digest(expected_frontend, 40)
            and data['backend'] == expected_backend and data['frontend'] == expected_frontend,
            'release_mismatch')
    require(data['overlay'] == hashlib.sha256(OVERLAY.read_bytes()).hexdigest(), 'overlay_drift')
    api = urlsplit(expected_origin)
    require(isinstance(api.hostname, str) and re.fullmatch(r'(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}', api.hostname)
            and api.port in (None, 443) and expected_origin == 'https://' + api.netloc and api.scheme == 'https'
            and api.username is None and api.password is None and api.hostname
            and not api.hostname.endswith(('.invalid', '.example', '.test', '.localhost'))
            and api.hostname != 'localhost' and data['connect'] == expected_origin + '/connect',
            'oauth_connect')
    start, end = timestamp(data['windowStart']), timestamp(data['windowEnd'])
    require(start < end and now < end and (phase == 'prepare' or now >= start), 'outside_window')
    duration = data['oauthCopySeconds']
    require(type(duration) is int and 0 < duration < (end - start).total_seconds(), 'oauth_copy_window')
    approved, until = timestamp(data['freeApprovedAt']), timestamp(data['freeValidUntil'])
    try:
        anniversary = approved.replace(year=approved.year + 1)
    except ValueError:
        anniversary = approved.replace(year=approved.year + 1, day=28)
    require(approved <= now and end <= until <= anniversary, 'free_purpose')
    active, matching = data['freeActive'], versions(data['freeMatching'])
    require(type(active) is int and active in matching
            and versions(data['freePersisted']) <= matching, 'free_key_history')
    required = REQUIRED + (POST if phase == 'verify' else ())
    receipts = data['receipts']
    require(isinstance(receipts, dict) and set(receipts) <= set(required), 'unexpected_receipt')
    ids, proofs = set(), set()
    for name in required:
        item = receipts.get(name)
        require(isinstance(item, dict) and set(item) == {'id', 'checkedAt', 'validUntil', 'proof', 'outcome'}
                and item['outcome'] == 'PASS' and digest(item['proof']), name)
        identity = uuid.UUID(item['id'])
        require(str(identity) == item['id'] and identity.int and identity not in ids
                and item['proof'] not in proofs, name)
        ids.add(identity)
        proofs.add(item['proof'])
        checked = timestamp(item['checkedAt'])
        require(checked <= now and timestamp(item['validUntil']) >= end
                and (name in POST or checked <= start)
                and (name not in POST or checked >= start), name)
    if phase == 'verify':
        stamps = {name: timestamp(receipts[name]['checkedAt']) for name in POST}
        require(stamps['maintenance'] <= stamps['oauth_0003_applied'] <= stamps['cutover_verified']
                <= stamps['companies_flag'] <= stamps['two_company_isolation'], 'cutover_order')
        require(stamps['cutover_verified'] <= stamps['jwt_pat_revoked'] <= stamps['companies_flag']
                and stamps['web_mfa_verified'] <= stamps['companies_flag']
                and stamps['companies_flag'] <= stamps['two_company_isolation'] <= stamps['rollback_fence']
                and all(stamps[key] >= stamps['cutover_verified'] for key in
                        ('web_mfa_verified', 'invitation_accepted', 'free_once', 'oauth_consent', 'rollback_fence')),
                'cutover_order')
    return {'status': 'LOCAL_EVIDENCE_CHECKED', 'phase': phase, 'receipts': len(ids),
            'sharedAccess': False, 'deploymentAuthorized': False}


def review(args, now):
    with args.bundle.open('rb') as stream:
        raw = stream.read(65537)
    require(0 < len(raw) <= 65536, 'bundle_size')
    # Verify the same bytes that will be parsed. Trust material is provided independently.
    result = subprocess.run(['openssl', 'dgst', '-sha256', '-verify', str(args.operator_key.resolve()),
                             '-signature', str(args.signature.resolve())],
                            input=raw, capture_output=True, timeout=5, check=False)
    require(result.returncode == 0, 'signature')
    return verify(json.loads(raw, object_pairs_hook=strict_pairs), args.backend, args.frontend,
                  args.ui_origin, args.phase, now)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase', choices=['prepare', 'verify'], required=True)
    for name in ('bundle', 'operator-key', 'signature'):
        parser.add_argument('--' + name, type=Path, required=True)
    for name in ('backend', 'frontend', 'ui-origin'):
        parser.add_argument('--' + name, required=True)
    try:
        result = review(parser.parse_args(), datetime.now(timezone.utc))
    except Blocked as error:
        result = {'status': 'BLOCKED', 'reason': str(error)}
    except (OSError, ValueError, TypeError, AttributeError, RecursionError, subprocess.SubprocessError):
        result = {'status': 'BLOCKED', 'reason': 'invalid_or_unavailable_local_evidence'}
    print(json.dumps(result, sort_keys=True))
    return 0 if result['status'] == 'LOCAL_EVIDENCE_CHECKED' else 1


if __name__ == '__main__':
    raise SystemExit(main())
