"""TAS-374. Disposable PostgreSQL restore exercise with A and B on one instance."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from types import SimpleNamespace
import uuid

import restore
from clean_start_e2e import Lab
from cutover import signed
from cutover_data import DOMAINS, ROOT, fixtures, digest, require, schema_manifest, uid
from cutover_resources import object_key
from operator_session import Local, atomic


def identity():
    return str(uuid.uuid4())


def fixture(base, sha, namespace=None):
    key = secrets.token_bytes(32)
    namespace = identity() if namespace is None else uid(namespace)
    a, b = fixtures(namespace)
    tenant = a['id']
    project, issue, upload, version = [identity() for _ in range(4)]
    args = SimpleNamespace(phase='apply', run_id=namespace, sha=sha, operator=identity(), environment='lab-restore',
                           lab_state=base/'inventory', adapter=None, backup=base/'backup', backup_key_file=base/'key',
                           target_tenant=tenant, backup_manifest_id=identity(), expected_security_version=2,
                           expected_tombstone_version=1)
    args.backup_key_file.write_bytes(key)
    args.backup_key_file.chmod(0o600)
    data = secrets.token_bytes(124)
    (base / version).write_bytes(data)
    (base / version).chmod(0o600)
    pin = dict(key=object_key(tenant, project, issue, upload, 'final'), upload=upload, version=version,
               etag=identity(), checksum=hashlib.sha256(data).hexdigest(), size=len(data))
    schemas = {n: v['schemaHash'] for n, v in schema_manifest().items()}

    def row(record, parent):
        content = 'test-' + identity()
        return dict(id=record, parent=parent, tenant=tenant, content=content, contentHash=digest(content))

    rows = {name: [] for name in restore.REGISTRY}
    rows.update(projects=[row(project, None)], issues=[row(issue, project)], issue_comments=[row(identity(), issue)],
                issue_attachments=[row(upload, issue)])
    capture = dict(id=identity(), sequence=1, kind='CAPTURE', tenant=tenant, confirmed=True, coverageUnits=12)
    refund = dict(capture, id=identity(), sequence=2, kind='REFUND', coverageUnits=3)
    backup = dict(id=args.backup_manifest_id, environment=args.environment, tenant=tenant, artifact=sha, schemas=schemas,
                  tombstoneVersion=1, capturedAt=time.time(), consistent=True, watermarks=dict.fromkeys(DOMAINS, 1),
                  rows=rows, objects=[pin], ledger=[capture], lifetime=4, previousOwner=b['owner'],
                  checksums={k: digest(v) for k, v in rows.items()}, objectsChecksum=digest([pin]),
                  ledgerChecksum=digest([capture]))
    live = dict(security=dict(version=2, owner=a['owner'], activeMembers=[a['owner']],
                              grants=[dict(member=a['owner'], project=project)]),
                securityVerified=True, tombstoneVersion=1, deleted=False, holds=[], retentionPolicy='ES_V1',
                policyVerified=True, restoreAllowed=True, maintenance=False, deletedResources=[],
                providerReconciled=True, ledger=[capture, refund], unknownAttempts=[], ledgerWatermark=2,
                floorVerified=True, lifetimeFloor=17, rows={}, objects={}, usage={})
    neighbor = dict(maintenance=False, rows={'projects': [dict(id=identity(), tenant=b['id'])]})
    state = dict(lab=True, environment=args.environment, sha=sha, revision=1, maintenance=False, restores={},
                 authorizedOperator=args.operator, inventoryComplete=True, backupKeyHash=hashlib.sha256(key).hexdigest(),
                 schemas=schemas, identities={a['owner']: 'ACTIVE', b['owner']: 'ACTIVE'},
                 backupCatalog={backup['id']: digest(backup)}, tenants={tenant: live, b['id']: neighbor})
    atomic(args.lab_state, state)
    atomic(args.backup, dict(payload=backup, signature=signed(backup, key)))
    return args, state, backup


class DatabaseDrill(Local):
    """Use a real isolated projection store. Only synthetic fixture rows enter this container."""
    def __init__(self, path, lab, operation):
        super().__init__(path)
        self.server = lab
        self.schema = 'restore_' + uid(operation).replace('-', '')
        self.a, self.b = [t['id'] for t in fixtures(operation)]
        self.sql(f"""
            CREATE ROLE drill_reader;
            CREATE TABLE live(tenant uuid, kind text, id uuid, record jsonb, PRIMARY KEY(tenant,kind,id));
            ALTER TABLE live ENABLE ROW LEVEL SECURITY;
            CREATE POLICY tenant_only ON live USING (tenant=current_setting('app.tenant_id')::uuid);
            GRANT SELECT ON live TO drill_reader;
            INSERT INTO live VALUES ('{self.b}','projects',gen_random_uuid(),'{{}}');
        """)
        self.before = self.checksums()

    def sql(self, sql):
        return self.server.sql('postgres', sql)

    def checksums(self):
        return dict(identities=digest(self.server.sql('auth', 'SELECT id FROM taska.users ORDER BY id')),
                    neighbor=digest(self.sql(f"SELECT * FROM live WHERE tenant='{self.b}' ORDER BY id")))

    def commit(self, before, state, operation, step, payload):
        staged = state['restores'][operation]['stage']
        schema = self.schema
        if step == 'restore-stage':
            records = [dict(kind=kind, **row) for kind, rows in staged['rows'].items() for row in rows]
            encoded = base64.b64encode(json.dumps(records).encode()).decode('ascii')
            self.sql(f"""BEGIN;
                CREATE SCHEMA IF NOT EXISTS {schema};
                CREATE TABLE IF NOT EXISTS {schema}.snapshot (LIKE live INCLUDING ALL,
                      CHECK (tenant='{self.a}'));
                INSERT INTO {schema}.snapshot
                  SELECT (r->>'tenant')::uuid, r->>'kind', (r->>'id')::uuid, r
                  FROM jsonb_array_elements(convert_from(decode('{encoded}','base64'),'UTF8')::jsonb) r
                  ON CONFLICT DO NOTHING;
                COMMIT;""")
        if step == 'restore-readiness':
            require(self.sql(f"SELECT count(*) FROM {schema}.snapshot") == '4' and self.before == self.checksums(),
                    'Invalid staged data')
        if step == 'restore-publish':
            self.sql(f"""BEGIN;
                DELETE FROM live WHERE tenant='{self.a}';
                INSERT INTO live SELECT * FROM {schema}.snapshot WHERE tenant='{self.a}';
                SET LOCAL ROLE drill_reader;
                SET LOCAL app.tenant_id='{self.a}';
                DO $test$ BEGIN
                    IF (SELECT count(*) FROM live) <> 4 OR EXISTS (SELECT FROM live WHERE tenant='{self.b}')
                    THEN RAISE EXCEPTION 'Invalid A scope'; END IF;
                END $test$;
                COMMIT;""")
        require(self.sql(f"""BEGIN; SET LOCAL ROLE drill_reader; SET LOCAL app.tenant_id='{self.b}';
                              SELECT count(*) FROM live; COMMIT;""") == '1', 'B lost access')
        super().commit(before, state, operation, step, payload)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture-run', type=uid, help='Shared isolated fixture identifier for TAS-378')
    namespace = parser.parse_args().fixture_run
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    with tempfile.TemporaryDirectory() as work, Lab() as lab:
        lab.migrate(schema_manifest())
        args, _, backup = fixture(Path(work), sha, namespace)
        lab.verify(args.run_id)
        source = DatabaseDrill(args.lab_state, lab, args.run_id)
        start = time.monotonic()
        result = restore.run(source, args)
        elapsed = time.monotonic() - start
        args.phase = 'verify'
        require(restore.run(source, args) == result and source.before == source.checksums(), 'Readback mismatch')
        live = source.read()['tenants'][args.target_tenant]
        require(live['usage']['coverageUnits'] == 9 and live['usage']['lifetime'] == 17
                and live['security']['owner'] != backup['previousOwner'], 'New facts lost')
        record = json.loads(source.sql("SELECT record FROM live WHERE kind='issues'"))
        require(record['content'] == backup['rows']['issues'][0]['content'], 'Issue content lost')
    if namespace:
        result.update(targetTenant=source.a, neighborTenant=source.b)
    print(json.dumps({**result, 'cleanup': 'PASS', 'acknowledgedSeconds': elapsed, 'databaseChecksums': source.before}))


if __name__ == '__main__':
    main()
