"""TAS-369. Replay the native SQL payloads in disposable databases, then prove tenant isolation."""
import json
import re
import subprocess
import time
import uuid

import cutover_data as data


class Lab:
    """No connection parameters. Only the exact container ID returned by this invocation is used."""
    def __init__(self):
        self.container = None

    def __enter__(self):
        self.container = subprocess.run(
            ['docker', 'run', '--rm', '--network', 'none', '--memory', '512m', '--cpus', '1',
             '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '-d', 'postgres:16'],
            check=True, text=True, capture_output=True, timeout=90).stdout.strip()
        data.require(re.fullmatch('[a-f0-9]{64}', self.container), 'Unexpected Docker reply')
        return self

    def __exit__(self, *_):
        subprocess.run(['docker', 'stop', '-t', '3', self.container],
                       check=True, capture_output=True, timeout=40)

    def sql(self, database, text):
        data.require(database in (*data.DOMAINS, 'auth', 'postgres'), 'Unexpected database')
        result = subprocess.run(['docker', 'exec', '-i', self.container, 'psql', '-XqAt',
                                 '-h', '127.0.0.1', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-d', database],
                                input=text, capture_output=True, text=True, timeout=120)
        if result.returncode:
            # This runner has no external data, only synthetic fixtures and checked-in migration SQL.
            first = next((s for s in result.stderr.splitlines() if 'ERROR:' in s), 'psql failed')
            raise data.Unsafe(database + ': ' + first[:140])
        return result.stdout.strip()

    def migrate(self, manifest):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                self.sql('postgres', 'SELECT 1;')
                break
            except data.Unsafe:
                time.sleep(0.5)
        self.sql('postgres', '\n'.join('CREATE DATABASE ' + n + ';' for n in ('auth', *data.DOMAINS)))
        auth = data.ROOT / 'auth-service/src/main/resources/db/changelog/changes'
        self.sql('auth', '\n'.join('BEGIN;\n' + f.read_text() + '\nCOMMIT;' for f in sorted(auth.glob('*.sql'))))
        self.sql('auth', """INSERT INTO taska.users(id,email,display_name,global_role,status)
                    VALUES(gen_random_uuid(),'kept@cutover.invalid','Kept','GLOBAL_ADMIN','ACTIVE');""")
        bootstrap = (data.ROOT / 'common-lib/src/main/resources/db/tenant/bootstrap.sql').read_text()
        for service in data.DOMAINS:
            setup = "CREATE EXTENSION IF NOT EXISTS pg_trgm;\n" if service == 'issue' else ''
            self.sql(service, setup + f"""BEGIN; SET LOCAL search_path=pg_catalog;
                         SET LOCAL taska.bootstrap_service='{service}'; SET LOCAL taska.bootstrap_schema='taska';
                         {bootstrap}
                         COMMIT;""")
            changes = list(data.changes(service))
            def batch(items):
                return '\n'.join(f'BEGIN; SET LOCAL ROLE taska_{service}_migrator;\n{sql}\nCOMMIT;'
                                 for _, sql in items)
            # Multiple transactions and a fresh session at the upgrade boundary.
            self.sql(service, batch(changes[:-1]))
            self.sql(service, batch(changes[-1:]))
            self.sql(service, data.schema_probe(service, manifest[service]['tables']))

    def verify(self, namespace):
        a, b = data.fixtures(namespace)
        for _ in range(2):
            for service, sql in data.seed_statements(namespace).items():
                self.sql(service, sql)
        expected = [('auth', 'users', 3), ('tenant', 'tenants', 2), ('tenant', 'quota_counters', 6),
                    ('tenant', 'tenant_memberships', 3), ('billing', 'subscriptions', 2),
                    ('workflow', 'tenant_workflow_templates', 2)]
        for service, relation, count in expected:
            actual = self.sql(service, 'SELECT count(*) FROM taska.' + relation)
            data.require(actual == str(count), 'Unexpected fixture count ' + relation)
        data.require(self.sql('auth', "SELECT count(*) FROM taska.users WHERE global_role='GLOBAL_ADMIN'") == '1',
                     'Administrator changed')
        self.sql('tenant', f"""
            BEGIN;
            SET LOCAL ROLE taska_tenant_app;
            SET LOCAL app.tenant_id='{a["id"]}';
            DO $test$ BEGIN
               IF (SELECT count(*) FROM taska.tenant_memberships) <> 1
                   OR EXISTS(SELECT FROM taska.tenants WHERE id='{b["id"]}')
               THEN RAISE EXCEPTION 'Foreign tenant visible'; END IF;
               BEGIN
                 INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                    VALUES('{b["id"]}',gen_random_uuid(),'MEMBER','ACTIVE');
                 RAISE EXCEPTION 'Cross tenant admission';
               EXCEPTION WHEN insufficient_privilege THEN NULL; END;
            END $test$;
            ROLLBACK;
            DO $test$ BEGIN
               BEGIN
                 INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                     VALUES(NULL,gen_random_uuid(),'MEMBER','ACTIVE');
                 RAISE EXCEPTION 'Nullable tenant';
               EXCEPTION WHEN not_null_violation THEN NULL; END;
            END $test$;""")
        self.verify_cleanup_guards(a, b)
        self.sql('workflow', f"""
            BEGIN;
            SET LOCAL ROLE taska_workflow_app;
            SET LOCAL app.tenant_id='{b["id"]}';
            DO $test$ BEGIN
              BEGIN
                INSERT INTO taska.workflow_provisioning_receipts(tenant_id,operation_id,template_id,template_copy_id)
                    VALUES('{b["id"]}',gen_random_uuid(),'11111111-1111-1111-1111-111111111111','{a["templateCopy"]}');
                RAISE EXCEPTION 'Tenant A copy linked to B';
              EXCEPTION WHEN foreign_key_violation THEN NULL; END;
            END $test$;
            ROLLBACK;""")


    def verify_cleanup_guards(self, a, b):
        # Exercise each owner's real app role. The inserted closure is always rolled back.
        for service in ('workflow', 'notification'):
            self.sql(service, f"""
                BEGIN;
                SET LOCAL ROLE taska_{service}_app;
                SET LOCAL app.tenant_id='{a["id"]}';
                INSERT INTO taska.tenant_cleanup_receipts(tenant_id,operation_id)
                    VALUES('{a["id"]}','{a["operation"]}');
                DO $test$ BEGIN
                    IF (SELECT count(*) FROM taska.tenant_cleanup_receipts) <> 1
                      THEN RAISE EXCEPTION 'Missing own closure receipt'; END IF;
                    BEGIN
                        INSERT INTO taska.tenant_cleanup_receipts(tenant_id,operation_id)
                            VALUES('{b["id"]}','{b["operation"]}');
                        RAISE EXCEPTION 'Cross-tenant closure accepted';
                    EXCEPTION WHEN insufficient_privilege THEN NULL; END;
                END $test$;
                SET LOCAL app.tenant_id='{b["id"]}';
                DO $test$ BEGIN
                    IF EXISTS(SELECT FROM taska.tenant_cleanup_receipts)
                      THEN RAISE EXCEPTION 'Foreign closure visible'; END IF;
                END $test$;
                ROLLBACK;""")
        self.sql('tenant', f"""
            BEGIN;
            SET LOCAL ROLE taska_tenant_app;
            SET LOCAL app.tenant_id='{a["id"]}';
            INSERT INTO taska.tenant_deletions(tenant_id,id,actor_id,request_key,challenge_id,accepted_version)
              VALUES('{a["id"]}','{a["operation"]}','{a["owner"]}',gen_random_uuid(),gen_random_uuid(),1);
            INSERT INTO taska.tenant_deletion_steps(tenant_id,operation_id,domain)
              VALUES('{a["id"]}','{a["operation"]}','workflow-service');
            SET LOCAL app.tenant_id='{b["id"]}';
            DO $test$ BEGIN
              IF EXISTS(SELECT FROM taska.tenant_deletion_steps)
                THEN RAISE EXCEPTION 'Foreign deletion step visible'; END IF;
              BEGIN
                INSERT INTO taska.tenant_deletion_steps(tenant_id,operation_id,domain)
                    VALUES('{b["id"]}','{a["operation"]}','workflow-service');
                RAISE EXCEPTION 'Foreign operation linked';
              EXCEPTION WHEN foreign_key_violation THEN NULL; END;
            END $test$;
            ROLLBACK;""")


def main():
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=data.ROOT, text=True).strip()
    manifest = data.schema_manifest()
    with Lab() as lab:
        lab.migrate(manifest)
        lab.verify(str(uuid.uuid4()))
    print(json.dumps({'status': 'PASS', 'cleanup': 'PASS', 'sha': sha, 'fixturesApplied': 2,
                      'tenantTables': {k: len(v['tables']) for k, v in manifest.items()},
                      'pendingTargetTables': {k: v['pending'] for k, v in manifest.items() if v['pending']}}))


if __name__ == '__main__':
    main()
