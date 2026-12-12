"""R01. Reproducible, fail-closed clean-start orchestration."""
import copy
from datetime import datetime, timezone
import hashlib
import hmac
import json
import re
import time

from cutover_data import (DOMAINS, PRESERVE, USER_ROWS, Unsafe, digest, fixtures, require,
                          schema_manifest, seed_statements, uid)
import cutover_resources as resources
import operator_session as ops


PHASES = ('maintenance', 'quiesce', *resources.PHASES, 'revoke', 'cleanup', 'provision', 'smoke', 'ready')
CHECKS = ('rest', 'rpc', 'jobs', 'objects', 'rls', 'oldIdentity', 'oldDeliveries')


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def signed(payload, secret):
    require(len(secret) >= 32, 'Weak backup verification key')
    return hmac.new(secret, digest(payload).encode('ascii'), hashlib.sha256).hexdigest()


def backup_receipt(path, key_path, plan, expected=None):
    require(path is not None and key_path is not None, 'Signed backup receipt required')
    receipt = json.loads(ops.private(path))
    key = ops.private(key_path, 8192)
    require(set(receipt) == {'payload', 'signature'} and hmac.compare_digest(signed(receipt['payload'], key),
            receipt['signature']), 'Invalid backup signature')
    body = receipt['payload']
    require(body['environment'] == plan['environment'] and body['sha'] == plan['sha']
            and body['runId'] == plan['runId'] and body['planHash'] == digest(plan)
            and body['schemaHash'] == digest(plan['schemas'])
            and body['inventoryHash'] == plan['initialHash']
            and body['resourcesHash'] == digest(plan['manifest']['resources'])
            and body['readProbe'] is True and body['capturedAt'] <= time.time() < body['validUntil'],
            'Backup is stale or does not bind this plan')
    require(uid(body['backupId']) and all(re.fullmatch('[a-f0-9]{64}', body[k])
            for k in ('databaseChecksum', 'objectChecksum', 'positionsChecksum')), 'Incomplete backup')
    checksum = digest(body)
    require(expected is None or expected == checksum, 'Different backup on resume')
    return checksum


def fence_context(state, args):
    uid(args.run_id)
    uid(args.operator)
    require(re.fullmatch(r'[a-z0-9][a-z0-9-]{1,63}', args.environment)
            and re.fullmatch('[a-f0-9]{40}', args.sha), 'Invalid environment or artifact')
    require(state['environment'] == args.environment and state['sha'] == args.sha
            and state['authorizedOperator'] == args.operator, 'Operator or environment mismatch')
    require(state['schemas'] == {n: v['schemaHash'] for n, v in schema_manifest().items()},
            'Unexpected service schema')
    require(state['inventoryComplete'] is True and state['traffic'] == 0 and
            type(state['revision']) is int and state['revision'] >= 0, 'Unverified inventory or live traffic')


def build(state, args):
    fence_context(state, args)
    require('cutover' not in state and not state['maintenance'], 'Another operation is active')
    require(set(state['stopped']) == set(resources.STOP_ORDER)
            and not any(state['stopped'].values()), 'Unexpected worker state')
    manifest = resources.plan(state, state['selectors'], args.run_id)
    require({'GLOBAL_ADMIN', 'CONFIG'} <= {r['kind'] for r in manifest['protected']},
            'Missing administrator or configuration allowlist')
    require(digest(manifest['protected']) == state['protectedHash'], 'Allowlist changed')
    return {'version': 1, 'environment': args.environment, 'sha': args.sha, 'operator': args.operator,
            'runId': args.run_id, 'initialHash': digest(state), 'schemas': state['schemas'],
            'manifest': manifest, 'fixtures': fixtures(args.run_id), 'steps': list(PHASES)}


def state_hash(state):
    return digest({k: v for k, v in state.items() if k != 'cutover'})


def smoke(state, plan):
    m = plan['manifest']
    protected = sorted((dict(id=r['id'], kind=r['kind'], version=r['version'], hash=digest(r))
                        for r in state['records'] if r['kind'] in PRESERVE), key=digest)
    require(protected == m['protected'], 'Protected records changed')
    old = {(r['kind'], r['id']) for r in m['records']}
    require(not any((r['kind'], r['id']) in old for r in state['records']), 'Old identities or rights survived')
    require(set(m['retiredTenants']) <= set(state['retired']), 'Old tenant still active')
    require(state['fixtures'] == plan['fixtures'] and set(m['newTenants']) ==
            {row['id'] for row in state['fixtures']}, 'Fixture mismatch')
    live = {(r['kind'], r['id']): r for r in state['resources']}
    for row in m['resources']:
        current = live.get((row['kind'], row['id']))
        if row['kind'] == 'object':
            require(current is None, 'Old object version still accessible')
        else:
            require(current and current['status'] == resources.ASYNC[row['kind']], 'Old delivery still active')
    probe = copy.deepcopy(state)
    probe['stopped']['consumers'] = False
    for t in m['newTenants']:
        event = {'tenantId': t, 'eventId': plan['runId'], 'schemaVersion': 2}
        require(resources.accepts(probe, event, m['nextGeneration']) and
                not resources.accepts(probe, event, m['generation']), 'Consumer fence failed')
        for retired in m['retiredTenants']:
            require(not resources.accepts(probe, dict(event, tenantId=retired), m['nextGeneration']),
                    'Retired tenant accepted')


def mutate(state, plan, step):
    state = copy.deepcopy(state)
    m = plan['manifest']
    payload = {}
    if step == 'maintenance':
        state['maintenance'] = True
        state['stopped']['admission'] = True
    else:
        require(state['maintenance'] and state['stopped']['admission'], 'Maintenance barrier missing')
    if step == 'quiesce':
        payload['stopOrder'] = list(resources.STOP_ORDER[1:])
        for role in payload['stopOrder']:
            state['stopped'][role] = True
    elif step in resources.PHASES:
        payload['exactVersions'] = []
        state = resources.apply_step(state, m, step, digest(m), payload['exactVersions'].append)
    elif step in ('revoke', 'cleanup'):
        targets = {(r['kind'], r['id']): r for r in m['records']
                   if (r['kind'] in USER_ROWS) == (step == 'revoke')}
        live = {(r['kind'], r['id']): r for r in state['records']}
        require(len(live) == len(state['records']) and all(key in live and digest(live[key]) == target['hash']
                for key, target in targets.items()), 'Record changed before cleanup')
        payload['records'] = list(targets.values())
        state['records'] = [r for key, r in live.items() if key not in targets]
    elif step == 'provision':
        state['fixtures'] = plan['fixtures']
        payload['seedHash'] = digest(seed_statements(plan['runId']))
    elif step in ('smoke', 'ready'):
        smoke(state, plan)
        if step == 'smoke':
            payload['probes'] = list(CHECKS)
        else:
            require(state['cutover']['steps'][-1]['name'] == 'smoke', 'Smoke not confirmed')
            state['stopped'] = dict.fromkeys(resources.STOP_ORDER, False)
            state['maintenance'] = False
    state['revision'] += 1
    return state, payload


def verify_live(source, state, plan):
    smoke(state, plan)
    if source.lab:
        require(state.get('labProbeFailure') is None, 'A/B drill failed')
        a, b = state['fixtures']
        require(a['owner'] != b['owner'] and a['plan'] != b['plan'] and
                b['members'][a['owner']] == 'MEMBER' and a['templateCopy'] != b['templateCopy'],
                'Lab permissions or plans overlap')
    else:
        response = source.request({'protocol': 1, 'action': 'smoke', 'runId': plan['runId'],
                                   'revision': state['revision'], 'checks': list(CHECKS)})
        require(response['runId'] == plan['runId'] and response['revision'] == state['revision']
                and all(response['checks'].get(k) is True for k in CHECKS), 'Unconfirmed A/B smoke')


def journal_check(state, args, key):
    journal = state['cutover']
    plan = journal['plan']
    require(plan['runId'] == args.run_id and plan['operator'] == args.operator
            and plan['sha'] == args.sha and plan['environment'] == args.environment
            and digest(plan) == args.plan_hash, 'Different plan or operator')
    require(hmac.compare_digest(journal['proof'], signed({k: v for k, v in journal.items() if k != 'proof'}, key))
            and journal['stateHash'] == state_hash(state)
            and [r['name'] for r in journal['steps']] == list(PHASES[:len(journal['steps'])])
            and all(r['status'] == 'PASS' for r in journal['steps']), 'Unverified checkpoint')
    return plan


def run(source, args):
    state = source.read()
    fence_context(state, args)
    report = {'environment': args.environment, 'sourceSha': args.sha, 'runId': args.run_id,
              'lab': source.lab, 'steps': [], 'failures': []}
    if args.phase in ('plan', 'dry-run'):
        plan = build(state, args)
        return dict(report, status='PASS', planHash=digest(plan), manifest=plan['manifest'],
                    schemas=plan['schemas'], steps=list(PHASES), nextSafeAction='BACKUP_AND_APPROVE')
    require(args.plan_hash and args.backup_key_file, 'Approved plan and verification key required')
    key = ops.private(args.backup_key_file, 8192)
    require(state['backupKeyHash'] == hashlib.sha256(key).hexdigest(), 'Unexpected backup authority')
    if 'cutover' in state:
        plan = journal_check(state, args, key)
        journal = state['cutover']
        require(args.phase != 'apply' or len(journal['steps']) == len(PHASES), 'Use resume for a partial run')
        if args.phase == 'verify' or len(journal['steps']) == len(PHASES):
            require(len(journal['steps']) == len(PHASES) and not state['maintenance']
                    and not any(state['stopped'].values()), 'Cutover incomplete')
            verify_live(source, state, plan)
            return dict(report, status='PASS', planHash=args.plan_hash, steps=journal['steps'],
                        nextSafeAction='COMPLETE')
        backup_receipt(args.backup, args.backup_key_file, plan, journal['backupHash'])
    else:
        require(args.phase == 'apply', 'No authoritative checkpoint')
        plan = build(state, args)
        require(args.plan_hash == digest(plan), 'Inventory drift or approval mismatch')
        journal = {'plan': plan, 'steps': [], 'backupHash': backup_receipt(args.backup, args.backup_key_file, plan)}
    for step in PHASES[len(journal['steps']):]:
        start = timestamp()
        try:
            if step in ('smoke', 'ready'):
                verify_live(source, state, plan)
            new, payload = mutate(state, plan, step)
            record = {'name': step, 'status': 'PASS', 'startedAt': start, 'completedAt': timestamp(),
                      'counts': {'rows': len(new['records']), 'resources': len(new['resources'])},
                      'checksum': state_hash(new), 'fence': new['revision']}
            checkpoint = {'plan': plan, 'steps': journal['steps'] + [record], 'backupHash': journal['backupHash'],
                          'stateHash': record['checksum']}
            checkpoint['proof'] = signed(checkpoint, key)
            new['cutover'] = checkpoint
            source.commit(state, new, args.run_id, step, payload)
            state, journal = new, checkpoint
        except (Unsafe, OSError, ValueError, KeyError, TypeError, TimeoutError) as failure:
            # Unknown outcome is reconciled exclusively from the next primary read.
            return dict(report, status='BLOCKED', planHash=args.plan_hash, steps=journal['steps'],
                        failures=[{'step': step, 'type': type(failure).__name__}],
                        nextSafeAction='READ_PRIMARY_AND_RESUME')
    return dict(report, status='PASS', planHash=args.plan_hash, steps=journal['steps'], nextSafeAction='COMPLETE')


def add_cli(sub):
    parser = sub.add_parser('b2b-cutover', help='R01. Scoped clean start and recovery')
    parser.add_argument('phase', choices=('plan', 'dry-run', 'apply', 'resume', 'verify'))
    parser.add_argument('--plan-hash')
    ops.add_source(parser)


def handle(args):
    try:
        report = run(ops.source(args), args)
    except (Unsafe, ValueError, KeyError, TypeError, OSError, TimeoutError) as failure:
        report = {'status': 'BLOCKED', 'runId': args.run_id if re.fullmatch('[a-f0-9-]{36}', args.run_id) else None,
                  'failures': [{'step': 'preflight', 'type': type(failure).__name__}],
                  'nextSafeAction': 'CHECK_SIGNED_PLAN_AND_PRIMARY'}
    return report, 0 if report['status'] == 'PASS' else 3
