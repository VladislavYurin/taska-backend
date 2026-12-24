"""TAS-578. Run the SDK acceptance test against two owned native companies."""
import base64
import os
import secrets
import time
import uuid
import xml.etree.ElementTree as ET

import e2e as e
import trusted_rpc_e2e as t
from issue_subresources_e2e import IssueSubresourcesLocal
from mcp_native_tokens import NativeMcpTokens


def wait_issue_readiness(client, project):
    """Проверяет холодный issue RPC чтением до первой SDK-команды."""
    t.wait_protected_read(client, '/api/v1/projects/' + project + '/issues', 200, timeout=120)


def create_owned_project(client, payload, *, timeout=60):
    """Восстанавливает только идемпотентную подготовку со строго прежними телом и ключом."""
    headers = {'Idempotency-Key': str(uuid.uuid4())}
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            response = client.request('POST', '/api/v1/projects', payload, headers)
            status = response.status
        except e.Blocked:
            status = 503
        if time.monotonic() >= deadline:
            break
        if status == 201:
            return response.json()
        e.require(status in (503, 504), 'Owned project preparation returned unexpected status %s' % status)
        time.sleep(1)
    raise e.Blocked('Idempotent project preparation deadline exceeded')


class NativeMcpLocal(NativeMcpTokens, IssueSubresourcesLocal):
    modules = IssueSubresourcesLocal.modules + ('mcp-server',)
    identities = IssueSubresourcesLocal.identities + ('mcp-server',)
    keep = False

    def __init__(self, root, store, state):
        super().__init__(root, store, state)
        self.marker = base64.b64encode(secrets.token_bytes(48)).decode()

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['APP_PRODUCT_NAME'] = 'Owned Ladzu 10%'
        env['JAVA_TOOL_OPTIONS'] = env.get('JAVA_TOOL_OPTIONS', '') + ' -Xmx192m -XX:+UseSerialGC -XX:TieredStopAtLevel=1'
        if name in ('api-gateway', 'mcp-server'):
            env['MCP_GATEWAY_SIGNING_SECRET'] = self.marker
        if name == 'api-gateway':
            # Восемь локальных JVM делят CPU; бюджет чтения совпадает с issue RPC фикстуры.
            env['PROJECT_GRPC_DEADLINE'] = '12000ms'
        if name == 'mcp-server':
            env.update(MCP_GATEWAY_URL='http://api-gateway:8080', AUTH_GRPC_HOST='auth-service',
                       AUTH_GRPC_PORT='9090', MCP_RESPONSE_TIMEOUT='15s', MCP_TOOL_TIMEOUT='45s')

    def start_applications(self):
        super().start_applications()
        self.refresh()
        self.compose('cp', str(self.public / 'trust.json'), 'mcp-server:/run/trust/trust.json')
        self.compose('up', '-d', '--no-deps', 'mcp-server', timeout=180)
        self.mcp_origin = 'http://' + self.compose('port', 'mcp-server', '8080').strip()
        self.wait_ready(self.mcp_origin)

    def verify_sdk(self, fixture):
        # The subprocess receives only a private path. No PAT in argv, XML properties or stdout.
        path = self.material / 'mcp-fixture.json'
        e.private_json(path, fixture)
        report = self.root / 'mcp-server/target/surefire-reports/TEST-ru.taska.mcp.McpComposeE2EIT.xml'
        previous = report.stat().st_mtime_ns if report.exists() else None
        key = 'TASKA_MCP_NATIVE_FIXTURE'
        before = os.environ.get(key)
        try:
            os.environ[key] = str(path)
            e.run_command(['./mvnw', '-B', '-ntp', '-pl', 'mcp-server', '-am', 'test',
                           '-Dtest=McpComposeE2EIT', '-Dsurefire.failIfNoSpecifiedTests=false',
                           '-Dtaska.mcp.compose=true'], self.root, 900,
                          diagnostic_path=self.dir / 'sdk-diagnostic.json')
        finally:
            if before is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = before
            path.unlink(missing_ok=True)
        e.require(report.is_file() and report.stat().st_mtime_ns != previous, 'No fresh SDK report')
        suite = ET.parse(report).getroot()
        e.require(suite.tag == 'testsuite' and int(suite.get('tests', '0')) > 0 and
                  all(suite.get(field) == '0' for field in ('errors', 'failures', 'skipped')), 'Incomplete SDK suite')

    def scenarios(self):
        actor, clients = self.seed()
        fixture = self.prepare_mcp_tokens(actor, clients)
        fixture.update(mcp=self.mcp_origin, gateway=self.state['origin'], productName='Owned Ladzu 10%')
        for (tenant, client), key in zip(clients, ('E2E', 'OTHER'), strict=True):
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,"
                     "name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph "
                     "FROM taska.workflow_templates WHERE code='DEFAULT';" % tenant)
            t.wait_protected_read(client, '/api/v1/projects/' + str(uuid.uuid4()), 404)
            # Отдельное чтение проверяет холодный workflow RPC до первой команды.
            t.wait_protected_read(client, '/api/v1/projects/' + str(uuid.uuid4()) + '/workflows', 404,
                                  timeout=120)
            project = create_owned_project(client, {'projectKey': key, 'name': 'MCP isolated project'})
            counts = self.sql('project_db', "SELECT (SELECT count(*) FROM taska.projects WHERE tenant_id='%s'),"
                              "(SELECT count(*) FROM taska.project_creation_operations WHERE tenant_id='%s'),"
                              "(SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s' AND event_type='ProjectCreated');"
                              % (tenant, tenant, tenant)).strip()
            e.require(counts == '1|1|1', 'Project preparation duplicated a project, operation or domain event')
            quota = self.sql('tenant_db', "SELECT used||'/'||reserved FROM taska.quota_counters "
                             "WHERE tenant_id='%s' AND resource='PROJECT';" % tenant).strip()
            e.require(quota == '1/0', 'Project preparation duplicated or leaked quota')
            self.ready_workflow(client, project['id'])
            t.wait_protected_read(client, '/api/v1/projects/' + project['id'] + '/members', 200)
            wait_issue_readiness(client, project['id'])
        self.verify_sdk(fixture)
        a, b = [tenant for tenant, _ in clients]
        for table, expected in [('issues', '2|1'), ('issue_comments', '1|0'), ('issue_worklogs', '1|0')]:
            observed = self.sql('issue_db', "SELECT count(*) FILTER(WHERE tenant_id='%s'),"
                                "count(*) FILTER(WHERE tenant_id='%s') FROM taska.%s;" % (a, b, table))
            e.require(observed.strip() == expected, 'MCP state mismatch in ' + table)
        logs = self.compose('logs', '--no-color')
        for field in ('read', 'write', 'other', 'expired', 'revoked', 'sessionA', 'sessionB'):
            e.require(fixture[field] not in logs, 'Fixture credential appeared in service output')
        if self.keep:
            credentials = self.material / 'credentials.json'
            e.private_json(credentials, {k: fixture[k] for k in ('mcp', 'gateway', 'read', 'write', 'tenantA')})
            print('MCP credentials file: ' + str(credentials), flush=True)
            input('Press Enter after client checks to clean up this stack. ')
        return {'nativeProjects': 'PASS', 'idempotentProjectPreparation': 'PASS', 'scopedPat': 'PASS', 'sdk': 'PASS',
                'sharedProductNameAndProtocolIdentity': 'PASS',
                'tenantIsolation': 'PASS', 'credentialPrivacy': 'PASS'}


def run(args):
    class Local(NativeMcpLocal):
        keep = args.keep
        skip_package = args.skip_package
        jre_image = args.jre_image or 'eclipse-temurin:21-jre'

    t.main(scenario='native-mcp', local_cls=Local, argv=['--cleanup', str(args.cleanup)] if args.cleanup else [])
