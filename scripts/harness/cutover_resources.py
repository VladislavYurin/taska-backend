"""TAS-370. Versioned resource plan and consumer admission for an isolated cutover."""
import base64
import copy
import json
import re
import subprocess

from cutover_data import Unsafe, digest, fixtures, require, selected_data, uid


ASYNC = {'outbox': 'CANCELLED', 'kafka': 'QUARANTINED', 'dlt': 'QUARANTINED',
         'invitation': 'REVOKED', 'job': 'CANCELLED'}
PHASES = ('fence', 'asynchronous', 'objects')
STOP_ORDER = ('admission', 'publishers', 'workers', 'consumers')


def object_key(tenant, project, issue, upload, part):
    require(part in ('staging', 'final'), 'Unsupported object class')
    return 'tenant/{}/project/{}/issue/{}/{}/{}'.format(
        uid(tenant), uid(project), uid(issue), uid(upload), part)


def _identity(row):
    return row['kind'], uid(row['id'])


def _version(row):
    require(type(row['version']) is int and row['version'] > 0, 'Invalid resource version')
    require(type(row['generation']) is int and row['generation'] >= 0, 'Invalid generation')
    return dict(id=uid(row['id']), kind=row['kind'], tenant=uid(row['tenant']), version=row['version'],
                generation=row['generation'], hash=digest(row))


def _position(row):
    topic, partition, offset = (row[k] for k in ('topic', 'partition', 'offset'))
    require(isinstance(topic, str) and re.fullmatch('[a-zA-Z0-9][a-zA-Z0-9._-]{0,248}', topic)
            and all(type(n) is int and n >= 0 for n in (partition, offset)), 'Invalid broker position')
    return dict(topic=topic, partition=partition, offset=offset)


def _object(row, state):
    bucket, key, version = (row[k] for k in ('bucket', 'key', 'objectVersion'))
    require(bucket in state['buckets'] and re.fullmatch('[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket),
            'Unapproved bucket')
    require(isinstance(version, str) and version != 'null' and re.fullmatch(r'[a-zA-Z0-9._+/=-]{1,1024}', version),
            'Immutable object version required')
    require(re.fullmatch('[0-9a-f]{64}', row['checksum']), 'Missing object checksum')
    if row.get('legacy') is True:
        # Legacy imports need an exact historical key digest from the approved ownership register.
        require(isinstance(key, str) and re.fullmatch('[a-zA-Z0-9_][a-zA-Z0-9_./-]{0,511}', key)
                and '..' not in key and not key.endswith('/') and not key.startswith('tenant/')
                and digest([bucket, key, version]) in state['legacyObjectRefs'], 'Unverified legacy key')
    else:
        require(key == object_key(row['tenant'], row['project'], row['issue'], row['upload'], row['part']),
                'Object path not bound to tenant')
    return dict(bucket=bucket, key=key, objectVersion=version, checksum=row['checksum'])


def plan(state, selectors, namespace):
    identities = selected_data(state, selectors, namespace)
    old = set(selectors['tenants'])
    new = {t['id'] for t in fixtures(namespace)}
    generation = state['generation']
    require(type(generation) is int and generation >= 0, 'Invalid generation')
    rows, seen, exact = [], set(), set()
    for row in state['resources']:
        identity = _identity(row)
        require(identity not in seen, 'Ambiguous resource identity')
        seen.add(identity)
        kind, tenant = row['kind'], uid(row['tenant'])
        if tenant not in old:
            require(row.get('user') not in selectors['users'], 'Unselected tenant dependency')
            continue
        require(tenant not in new and row.get('test') is True and row['generation'] == generation,
                'Resource is not an owned old generation')
        require(row.get('user') is None or row['user'] in selectors['users'], 'Unselected recipient')
        item = _version(row)
        if kind == 'object':
            item.update(_object(row, state))
            require(any(record['kind'] == 'projects' and record['id'] == row['project']
                        and record['tenant'] == tenant for record in state['records']), 'Unselected project object')
            address = (item['bucket'], item['key'], item['objectVersion'])
        elif kind in ('kafka', 'dlt'):
            item.update(_position(row))
            item['eventId'] = uid(row['eventId'])
            address = (item['topic'], item['partition'], item['offset'])
        elif kind in ASYNC:
            address = identity
        else:
            raise Unsafe('Unknown asynchronous resource')
        require(address not in exact, 'Ambiguous cleanup address')
        exact.add(address)
        rows.append(item)
    # A version or offset reused by another tenant makes the whole plan unsafe.
    for row in state['resources']:
        if row['tenant'] in old:
            continue
        if row['kind'] == 'object':
            require((row['bucket'], row['key'], row['objectVersion']) not in exact, 'Shared object')
        if row['kind'] in ('kafka', 'dlt'):
            require((row['topic'], row['partition'], row['offset']) not in exact, 'Shared broker record')
    return {**identities, 'resources': sorted(rows, key=digest), 'retiredTenants': sorted(old),
            'newTenants': sorted(new), 'generation': generation, 'nextGeneration': generation + 1}


def install_fence(state, manifest):
    require(all(state['stopped'].get(k) is True for k in STOP_ORDER), 'Producers or consumers still active')
    require(state['generation'] == manifest['generation'], 'Generation drift')
    # Other companies on the same topics keep their previous generation.
    for tenant in manifest['retiredTenants']:
        state['retired'][tenant] = manifest['generation']
    for tenant in manifest['newTenants']:
        require(tenant not in state['retired'], 'Tenant identity reused')
        state['tenantGenerations'][tenant] = manifest['nextGeneration']
    state['generation'] = manifest['nextGeneration']
    state['blockedEventIds'] = sorted(set(state['blockedEventIds']) |
                                      {r.get('eventId', r['id']) for r in manifest['resources']
                                       if r['kind'] in ('kafka', 'dlt', 'outbox', 'job', 'invitation')})


def apply_step(current, manifest, phase, approved_hash, remove_version=None):
    """Pure state transition. The caller persists the returned journal with compare-and-swap."""
    require(digest(manifest) == approved_hash and phase in PHASES, 'Invalid approved resource plan')
    state = copy.deepcopy(current)
    receipts = state.setdefault('resourceReceipts', {})
    completed = receipts.setdefault(approved_hash, [])
    if phase in completed:
        return state
    require(completed == list(PHASES[:PHASES.index(phase)]), 'Resource phases out of order')
    require(all(state['stopped'].get(k) is True for k in STOP_ORDER), 'Missing maintenance fence')
    if phase == 'fence':
        install_fence(state, manifest)
    else:
        require(state['generation'] == manifest['nextGeneration']
                and all(t in state['retired'] for t in manifest['retiredTenants']), 'Fence lost')
        targets = {_identity(r): r for r in manifest['resources']
                   if (r['kind'] == 'object') == (phase == 'objects')}
        live = {_identity(r): r for r in state['resources']}
        require(len(live) == len(state['resources']), 'Duplicate resource')
        require(all(k in live and digest(live[k]) == target['hash'] for k, target in targets.items()),
                'Changed resource')
        for key, target in targets.items():
            kind, _ = key
            if kind == 'object':
                require(remove_version is not None, 'No approved object adapter')
                remove_version(target)
                del live[key]
            else:
                live[key]['status'] = ASYNC[kind]
                live[key]['version'] += 1
        state['resources'] = list(live.values())
    completed.append(phase)
    return state


def accepts(state, event, transport_generation):
    """No fallback to a global/default tenant. Pair with a durable inbox transaction."""
    try:
        tenant, event_id = uid(event['tenantId']), uid(event['eventId'])
        return (not state['stopped']['consumers'] and type(transport_generation) is int
                and type(event['schemaVersion']) is int and event['schemaVersion'] >= 2
                and event_id not in state['blockedEventIds'] and tenant not in state['retired']
                and state['tenantGenerations'].get(tenant) == transport_generation
                and [tenant, event_id] not in state['inbox'])
    except (Unsafe, TypeError, KeyError):
        return False


class S3Versions:
    """Version-only AWS CLI adapter. No prefix, listing, recursive or bucket operations."""
    def __init__(self, account):
        require(re.fullmatch('[0-9]{12}', account), 'Expected account required')
        self.account = account

    def _invoke(self, operation, item):
        args = ['aws', 's3api', operation, '--expected-bucket-owner', self.account,
                '--bucket', item['bucket'], '--key', item['key'], '--version-id', item['objectVersion'],
                '--output', 'json', '--no-cli-pager']
        if operation == 'head-object':
            args.extend(['--checksum-mode', 'ENABLED'])
        result = subprocess.run(args, timeout=30, capture_output=True, text=True)
        if operation == 'head-object' and result.returncode and '(404)' in result.stderr:
            return None
        require(result.returncode == 0, 'Object operation failed')
        return json.loads(result.stdout)

    def remove(self, item):
        head = self._invoke('head-object', item)
        if head is None:
            return
        require(head.get('VersionId') == item['objectVersion'] and
                head.get('ChecksumSHA256') == base64.b64encode(bytes.fromhex(item['checksum'])).decode(),
                'Object version or content changed')
        result = self._invoke('delete-object', item)
        require(result.get('VersionId') == item['objectVersion']
                and self._invoke('head-object', item) is None, 'Unconfirmed object deletion')
