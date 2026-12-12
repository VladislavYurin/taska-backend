"""R02: reconcile a signed, point-consistent backup inside one tenant admission fence."""
import copy
import hashlib
import hmac
import json
import re
import time

from cutover import signed
from cutover_data import DOMAINS, Unsafe, digest, require, schema_manifest, uid
from cutover_resources import object_key
import operator_session as ops


PHASES = ('maintenance', 'manifest', 'stage', 'objects', 'reconcile', 'readiness', 'publish', 'receipt')
# Target data only. Current identity, ACL, security, provider and tombstone facts are authoritative.
REGISTRY = {'projects': None, 'workflows': 'projects', 'statuses': 'workflows', 'issues': 'projects',
            'issue_comments': 'issues', 'issue_attachments': 'issues'}
PAYMENTS = ('CAPTURE', 'REFUND', 'DISPUTE', 'REVERSAL')


def count(value):
    require(type(value) is int and value >= 0, 'Invalid counter')
    return value


def scope(args, state, key):
    tenant = uid(args.target_tenant)
    require(uid(args.operator) == state['authorizedOperator'] and args.environment == state['environment']
            and re.fullmatch('[a-z0-9][a-z0-9-]{1,63}', args.environment)
            and state['sha'] == args.sha and re.fullmatch('[0-9a-f]{40}', args.sha)
            and hashlib.sha256(key).hexdigest() == state['backupKeyHash'] and len(key) >= 32
            and state['inventoryComplete'] is True and tenant in state['tenants']
            and state['maintenance'] is False, 'Unverified restore scope')
    return dict(tenant=tenant, run=uid(args.run_id), operator=args.operator, sha=args.sha,
                environment=args.environment, backup=uid(args.backup_manifest_id),
                security=count(args.expected_security_version), tombstone=count(args.expected_tombstone_version))


def guards(live, request):
    require(live['security']['version'] == request['security'] and live['tombstoneVersion'] == request['tombstone']
            and live['deleted'] is False and live['holds'] == [] and live['retentionPolicy'] == 'ES_V1'
            and live['policyVerified'] is True and live['restoreAllowed'] is True, 'Current policy blocks restore')


def manifest(args, key, state, request, started):
    signed_doc = json.loads(ops.private(args.backup))
    doc = signed_doc['payload']
    require(hmac.compare_digest(signed_doc['signature'], signed(doc, key))
            and doc['id'] == request['backup'] and doc['environment'] == request['environment']
            and doc['tenant'] == request['tenant'] and doc['artifact'] == request['sha']
            and digest(doc) == state['backupCatalog'][request['backup']]
            and doc['tombstoneVersion'] == request['tombstone']
            and 0 < doc['capturedAt'] <= started and doc['consistent'] is True,
            'Invalid snapshot or target')
    schemas = {n: v['schemaHash'] for n, v in schema_manifest().items()}
    require(state['schemas'] == doc['schemas'] == schemas and set(doc['watermarks']) == set(DOMAINS)
            and all(count(v) > 0 for v in doc['watermarks'].values())
            and set(doc['rows']) == set(REGISTRY)
            and doc['checksums'] == {name: digest(rows) for name, rows in doc['rows'].items()}
            and doc['objectsChecksum'] == digest(doc['objects'])
            and doc['ledgerChecksum'] == digest(doc['ledger']), 'Incomplete or inconsistent backup')
    return doc


def select(doc, live):
    ids = {}
    for table, parent in REGISTRY.items():
        rows = doc['rows'][table]
        require(isinstance(rows, list), 'Missing rows')
        ids[table] = set()
        for row in rows:
            require(set(row) == {'tenant', 'id', 'parent', 'contentHash', 'content'} and row['tenant'] == doc['tenant']
                    and uid(row['id']) not in ids[table] and row['id'] not in live['deletedResources']
                    and isinstance(row['content'], str) and row['contentHash'] == digest(row['content'])
                    and (row['parent'] in ids[parent] if parent else row['parent'] is None),
                    'Wrong owner, deleted resource or invalid composite foreign key')
            ids[table].add(row['id'])
    return copy.deepcopy(doc['rows'])


def versions(source, request, doc):
    issues = {i['id']: i['parent'] for i in doc['rows']['issues']}
    refs = {a['id']: a['parent'] for a in doc['rows']['issue_attachments']}
    pinned = {}
    for obj in doc['objects']:
        upload = uid(obj['upload'])
        issue = refs[upload]
        key = object_key(request['tenant'], issues[issue], issue, upload, 'final')
        require(upload not in pinned and obj['key'] == key and isinstance(obj['version'], str)
                and obj['version'].strip() and obj['version'] != 'null' and obj['etag']
                and re.fullmatch('[0-9a-f]{64}', obj['checksum']), 'Missing immutable object reference')
        size = count(obj['size'])
        if source.lab:
            data = ops.private(source.path.parent / uid(obj['version']))
            require(len(data) == size and hashlib.sha256(data).hexdigest() == obj['checksum'], 'Missing pinned bytes')
        else:
            probe = source.request(dict(protocol=1, action='restore-object-probe', scope=request, object=obj))
            require(probe == dict(readable=True, objectHash=digest(obj)), 'Object read failed')
        pinned[upload] = obj
    require(set(pinned) == set(refs), 'Attachment without a pinned version')
    return pinned


def projections(doc, state, live):
    security = live['security']
    members = security['activeMembers']
    require(live['securityVerified'] is True and uid(security['owner']) in members
            and all(state['identities'][uid(i)] == 'ACTIVE' for i in members)
            and all(g['member'] in members and g['project'] in {p['id'] for p in doc['rows']['projects']}
                    for g in security['grants']), 'Inactive owner, membership or stale ACL')
    ledger = live['ledger']
    require(live['providerReconciled'] is True and live['unknownAttempts'] == []
            and live['ledgerWatermark'] == len(ledger) and ledger[:len(doc['ledger'])] == doc['ledger']
            and len({uid(f['id']) for f in ledger}) == len(ledger), 'Unconfirmed payment facts')
    credits = 0
    for sequence, fact in enumerate(ledger, start=1):
        require(fact['sequence'] == sequence and fact['tenant'] == doc['tenant'] and fact['kind'] in PAYMENTS
                and fact['confirmed'] is True, 'Inconsistent provider history')
        credits += count(fact['coverageUnits']) * (1 if fact['kind'] in ('CAPTURE', 'REVERSAL') else -1)
    require(credits >= 0 and live['floorVerified'] is True, 'Unknown coverage or lifetime floor')
    return dict(lifetime=max(count(doc['lifetime']), count(live['lifetimeFloor'])),
                issues=len(doc['rows']['issues']), storageBytes=sum(obj['size'] for obj in doc['objects']),
                members=len(members), coverageUnits=credits, securityHash=digest(security),
                ledgerHash=digest(ledger))


def neighbors(state, target):
    return {k: {'count': sum(len(rows) for rows in t['rows'].values()), 'checksum': digest(t)}
            for k, t in state['tenants'].items() if k != target}


def smoke(source, request, state, staged):
    if not source.lab:
        probes = source.request(dict(protocol=1, action='restore-readiness', scope=request,
                                     stagedHash=digest(staged), revision=state['revision']))
        require(probes == dict(stagedHash=digest(staged), revision=state['revision'],
                               acl=True, rls=True, objectRead=True, neighborAdmission=True),
                'Readiness not proven')
    require(all(t['maintenance'] is False for k, t in state['tenants'].items() if k != request['tenant']),
            'Neighbor admission blocked')


def advance(source, state, request, journal, doc, step):
    tenant = request['tenant']
    live = state['tenants'][tenant]
    staged = journal['stage']
    if step == 'maintenance':
        require(live['maintenance'] is False, 'Another fence in force')
        live['maintenance'] = True
        live['restoreFence'] = request['run']
        return
    if step == 'receipt':
        # The primary already acknowledged the atomic publication. No further tenant changes.
        journal['rtoSeconds'] = time.time() - journal['startedAt']
        require(journal['rtoSeconds'] >= 0, 'Invalid elapsed time')
        return
    require(live['maintenance'] is True and live['restoreFence'] == request['run'], 'Fence lost')
    guards(live, request)
    if step == 'manifest':
        journal['manifestHash'] = digest(doc)
        journal['rpoSeconds'] = time.time() - doc['capturedAt']
        require(journal['rpoSeconds'] >= 0, 'Invalid snapshot age')
        return
    require(digest(doc) == journal['manifestHash'], 'Snapshot changed')
    rows = select(doc, live)
    if step == 'stage':
        staged['rows'] = rows
        return
    require(staged['rows'] == rows, 'Staging drift')
    files = versions(source, request, doc)
    if step == 'objects':
        staged['objects'] = files
        return
    require(staged['objects'] == files, 'Object drift')
    usage = projections(doc, state, live)
    if step == 'reconcile':
        staged['usage'] = usage
        return
    require(staged['usage'] == usage, 'Current projections changed')
    smoke(source, request, state, staged)
    if step == 'publish':
        live.update(staged)
        live['maintenance'] = False
        del live['restoreFence']
        journal['publishedHash'] = digest(staged)
        journal['stage'] = {}


def run(source, args):
    key = ops.private(args.backup_key_file, 8192)
    state = source.read()
    request = scope(args, state, key)
    tenant = request['tenant']
    operation = request['run']
    journal = state['restores'].get(operation)
    if journal is None:
        require(args.phase == 'apply', 'Unknown operation')
        journal = dict(scope=request, startedAt=time.time(), steps=[], stage={},
                       neighborBefore=neighbors(state, tenant), identitiesBefore=digest(state['identities']))
    else:
        require(journal['scope'] == request and hmac.compare_digest(
            signed({k: v for k, v in journal.items() if k != 'proof'}, key), journal['proof']),
            'Different restore or invalid checkpoint')
        require([step['name'] for step in journal['steps']] == list(PHASES[:len(journal['steps'])]),
                'Unexpected restore sequence')
        if len(journal['steps']) == len(PHASES):
            return report(journal)
        require(args.phase == 'resume', 'Incomplete operation requires resume')
    for step in PHASES[len(journal['steps']):]:
        updated = copy.deepcopy(state)
        checkpoint = copy.deepcopy(journal)
        doc = None if step in ('maintenance', 'receipt') else manifest(args, key, state, request, journal['startedAt'])
        advance(source, updated, request, checkpoint, doc, step)
        require(neighbors(updated, tenant) == neighbors(state, tenant)
                and updated['identities'] == state['identities'], 'Non-target data changed')
        updated['revision'] = count(state['revision']) + 1
        checkpoint['steps'].append(dict(name=step, revision=updated['revision'],
                                        checksum=digest([updated['tenants'][tenant], checkpoint['stage']])))
        if step == 'publish':
            checkpoint.update(neighborAfter=neighbors(updated, tenant), identitiesAfter=digest(updated['identities']))
        checkpoint.pop('proof', None)
        checkpoint['proof'] = signed(checkpoint, key)
        updated['restores'][operation] = checkpoint
        source.commit(state, updated, operation, 'restore-' + step, dict(scope=request))
        journal, state = checkpoint, updated
    return report(journal)


def report(journal):
    return dict(status='PASS', sha=journal['scope']['sha'], operationId=journal['scope']['run'],
                **{k: journal[k] for k in ('rpoSeconds', 'rtoSeconds', 'steps', 'neighborBefore',
                                           'neighborAfter', 'identitiesBefore', 'identitiesAfter',
                                           'manifestHash', 'publishedHash')})


def add_cli(sub):
    parser = sub.add_parser('b2b-restore', help='R02. Restore a single tenant')
    parser.add_argument('phase', choices=('apply', 'resume', 'verify'))
    parser.add_argument('--target-tenant', required=True)
    parser.add_argument('--backup-manifest-id', required=True)
    parser.add_argument('--expected-security-version', required=True, type=int)
    parser.add_argument('--expected-tombstone-version', required=True, type=int)
    ops.add_source(parser)


def handle(args):
    try:
        return run(ops.source(args), args), 0
    except (Unsafe, OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, OverflowError) as error:
        return dict(status='BLOCKED', failure=type(error).__name__,
                    nextSafeAction='CHECK_PRIMARY_FENCE_BACKUP_AND_POLICY'), 3
