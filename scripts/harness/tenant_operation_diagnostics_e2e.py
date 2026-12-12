"""TAS-492. Exercise private correlation from an isolated durable error to an alert."""
import json
import re
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_work_e2e import TenantWorkLocal


class DiagnosticLocal(TenantWorkLocal):
    def scenarios(self):
        report = super().scenarios()
        company = self.sql('tenant_db', 'SELECT id FROM taska.tenants ORDER BY id LIMIT 1').strip()
        e.require(str(uuid.UUID(company)) == company, 'Missing owned company')
        operation = str(uuid.uuid4())
        # A reference with a disallowed event type must be rejected before publication.
        self.sql('tenant_db', f"""
            INSERT INTO taska.outbox_events(id,tenant_id,aggregate_id,aggregate_type,
                       aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)
              VALUES('{operation}','{company}','{company}','tenant',99123,'Bad.Reference',2,
                     '{{"private":"owned-never-export"}}'::jsonb,gen_random_uuid(),'NEW',now())
        """)
        self.eventually(f"""SELECT status='FAILED' AND last_error_code='PERMANENT'
                        FROM taska.outbox_events WHERE id='{operation}'""",
                        'Invalid work did not reach a terminal state')
        endpoint = 'http://' + self.compose('port', 'tenant-service', '8080').strip()
        scrape = e.Http(endpoint).expect('GET', '/actuator/prometheus', 200).body.decode()
        samples = [line for line in scrape.splitlines() if line.startswith('taska_work_failure_reference{')
                   and 'reason="INVALID_ENVELOPE"' in line and 'purpose="OUTBOX"' in line]
        e.require(len(samples) == 1, 'Expected one bounded failure sample')
        reference = str(int(float(samples[0].split()[1])))
        e.require(re.fullmatch('[0-9]{15}', reference), 'Expected a lossless metric reference')
        for label in ('tenant_id', 'user_id', 'operation_id', 'correlation_id', 'request_id'):
            e.require(label + '=' not in samples[0], 'Unbounded metric dimension')
        e.require(not any(s in scrape for s in (operation, company, 'owned-never-export')),
                  'Unrestricted ID or payload in aggregate scrape')
        private_logs = self.compose('logs', '--no-color', '--tail', '200', 'tenant-service')
        prefix = '{"event":"tenant_work_failure"'
        entries = [json.loads(line[line.index(prefix):]) for line in private_logs.splitlines()
                   if prefix in line and reference in line]
        e.require(len(entries) == 1 and entries[0] == {
            'event': 'tenant_work_failure', 'purpose': 'OUTBOX',
            'reason': 'INVALID_ENVELOPE', 'correlation_id': reference,
            'tenant_id': company, 'operation_id': operation
        }, 'Failure could not be found in the private structured log')
        self.verify_rule(reference)
        report.update(boundedLabels='PASS', privateCorrelation='PASS', syntheticAlert='PASS')
        return report

    def verify_rule(self, reference):
        # No Prometheus service or Alertmanager is contacted. Only a synthetic isolated series
        # and a read-only copy of the exact alert rules enter this throwaway process.
        directory = self.dir / 'operator-proof'
        directory.mkdir(mode=0o755)
        source = self.root / 'infra/prometheus'
        rules = 'taska-tenant-operations.yml'
        (directory / rules).write_bytes((source / 'alerts' / rules).read_bytes())
        suite = (source / 'tests' / 'taska-tenant-operations.test.yml').read_text()
        suite = suite.replace('../alerts/', '').replace('123456789012345', reference)
        suite = suite.replace('QUARANTINED', 'INVALID_ENVELOPE')
        (directory / 'proof.yml').write_text(suite)
        directory.chmod(0o755)
        for path in directory.iterdir():
            path.chmod(0o644)
        e.run_command(['docker', 'run', '--rm', '--network=none', '--cpus=1', '--memory=192m',
                       '--read-only', '--tmpfs', '/tmp:rw,noexec,nosuid,size=48m',
                       '--entrypoint=/bin/promtool', '--cap-drop=ALL',
                       '-v', str(directory) + ':/proof:ro', 'prom/prometheus:v3.13.0',
                       'test', 'rules', '/proof/proof.yml'], self.root, timeout=120)


if __name__ == '__main__':
    t.main(scenario='tenant-operation-diagnostics', local_cls=DiagnosticLocal)
