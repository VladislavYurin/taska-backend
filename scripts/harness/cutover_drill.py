"""One disposable R01 run with PostgreSQL schemas, a synthetic old identity and pinned file versions."""
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from types import SimpleNamespace
import uuid

import cutover
from clean_start_e2e import Lab
from cutover_data import ROOT, digest, fixtures, require, schema_manifest, selected_data, uid
from cutover_resources import STOP_ORDER, object_key
from operator_session import Local, atomic


def identity():
    return str(uuid.uuid4())


class Drill(Local):
    def __init__(self, path, lab):
        super().__init__(path)
        self.server = lab

    def commit(self, before, state, operation, step, payload):
        if step == 'objects':
            for item in payload['exactVersions']:
                version = self.path.parent / uid(item['objectVersion'])
                if version.exists():
                    require(hashlib.sha256(version.read_bytes()).hexdigest() == item['checksum'], 'Version drift')
                    version.unlink()
        if step == 'cleanup':
            original = uid(before['selectors']['users'][0])
            self.server.sql('auth', f"""DELETE FROM taska.users WHERE id='{original}' AND global_role='USER'
                                      AND email='old@cutover.invalid';""")
        if step == 'provision':
            self.server.verify(operation)
            # Same address, unrelated identity. Never link it to historical grants.
            self.server.sql('auth', """INSERT INTO taska.users(id,email,display_name,status,global_role)
                  VALUES(gen_random_uuid(),'old@cutover.invalid','New','ACTIVE','USER');""")
            new = uid(self.server.sql('auth', "SELECT id FROM taska.users WHERE email='old@cutover.invalid'"))
            require(new not in before['selectors']['users'] and
                    self.server.sql('tenant', f"SELECT count(*) FROM taska.tenant_memberships WHERE user_id='{new}'") == '0',
                    'Identity resurrected')
        super().commit(before, state, operation, step, payload)


def main():
    namespace, operator, user, tenant, project, issue, upload = [identity() for _ in range(7)]
    auth = secrets.token_bytes(32)
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    schemas = schema_manifest()
    with tempfile.TemporaryDirectory() as work, Lab() as server:
        server.migrate(schemas)
        server.sql('auth', f"""INSERT INTO taska.users(id,email,display_name,status,global_role)
                       VALUES('{user}','old@cutover.invalid','Old','ACTIVE','USER');""")
        admin = uid(server.sql('auth', "SELECT id FROM taska.users WHERE global_role='GLOBAL_ADMIN'"))
        base = Path(work)
        source = Drill(base / 'operations.json', server)
        args = SimpleNamespace(phase='plan', run_id=namespace, sha=sha, operator=operator,
                               environment='lab-cutover', backup=base/'receipt', backup_key_file=base/'key')
        args.backup_key_file.write_bytes(auth)
        args.backup_key_file.chmod(0o600)
        selectors = dict(users=[user], tenants=[tenant])

        def row(kind, record_id, **kw):
            return dict(id=record_id, kind=kind, version=1, test=True, **kw)

        files = []
        for t in [tenant, *(f['id'] for f in fixtures(namespace))]:
            version = identity()
            key = object_key(t, project, issue, upload, 'final')
            (base / version).write_bytes(key.encode())
            files.append(row('object', identity(), tenant=t, project=project, issue=issue, upload=upload,
                             part='final', bucket='owned-bucket', key=key, generation=1, objectVersion=version,
                             checksum=hashlib.sha256(key.encode()).hexdigest()))
        state = dict(lab=True, environment=args.environment, sha=sha, authorizedOperator=operator,
                     backupKeyHash=hashlib.sha256(auth).hexdigest(), revision=1, inventoryComplete=True,
                     schemas={n: v['schemaHash'] for n, v in schemas.items()}, traffic=0,
                     generation=1, maintenance=False, buckets=['owned-bucket'], legacyObjectRefs=[],
                     selectors=selectors, stopped=dict.fromkeys(STOP_ORDER, False), retired={},
                     blockedEventIds=[], tenantGenerations={tenant: 1}, inbox=[],
                     records=[row('GLOBAL_ADMIN', admin), row('CONFIG', identity()), row('users', user, role='USER'),
                              row('credentials', identity(), user=user), row('tenants', tenant, owner=user),
                              row('projects', project, tenant=tenant)], resources=files + [
                              row('outbox', identity(), tenant=tenant, generation=1, status='PENDING'),
                              row('kafka', identity(), tenant=tenant, generation=1, topic='lab', eventId=identity(),
                                  partition=0, offset=3, status='PENDING')])
        state['protectedHash'] = digest(selected_data(state, selectors, namespace)['protected'])
        atomic(source.path, state)
        plan = cutover.build(state, args)
        args.plan_hash = digest(plan)
        atomic(base / 'backup', state)
        archived = json.loads((base / 'backup').read_bytes())
        proof = dict(backupId=identity(), runId=namespace, sha=sha, environment=args.environment,
                     planHash=args.plan_hash, inventoryHash=digest(archived), resourcesHash=digest(plan['manifest']['resources']),
                     schemaHash=digest(state['schemas']), readProbe=archived == state, capturedAt=time.time()-1,
                     validUntil=time.time()+1800, databaseChecksum=digest(archived['records']),
                     objectChecksum=digest(files), positionsChecksum=digest(archived['resources'][-1]))
        atomic(args.backup, {'payload': proof, 'signature': cutover.signed(proof, auth)})
        args.phase = 'apply'
        report = cutover.run(source, args)
        require(report['status'] == 'PASS', 'Drill blocked')
        args.phase = 'verify'
        require(cutover.run(source, args) == report, 'Checkpoint drift')
        require([(base / f['objectVersion']).exists() for f in files] == [False, True, True], 'Version scope failed')
    print(json.dumps({**report, 'cleanup': 'PASS'}))


if __name__ == '__main__':
    main()
