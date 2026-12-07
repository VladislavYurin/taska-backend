"""TAS-543: real browser/AS/REST/auth/tenant/billing, owned fixtures and cleanup only.

OAuth AS shares the owned auth container's loopback interface so the existing
test-only HTTP bridge exception needs no product TLS bypass. AS -> auth is mTLS.
The company-picker UI (TAS-544) is represented by its documented REST contract.
Requires Node, Playwright on NODE_PATH, and a local Chrome (BROWSER_CHANNEL).
"""
import hashlib
import json
from pathlib import Path
import secrets
import shutil
import socket
import tempfile
import time
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from capabilities_e2e import CapabilitiesLocal
from tenant_rename_e2e import TenantRenameLocal


class TenantOAuthConsentLocal(CapabilitiesLocal):
    modules = ('auth-service', 'tenant-service', 'billing-service', 'api-gateway')
    identities = CapabilitiesLocal.identities + ('oauth-server',)
    user = TenantRenameLocal.user

    def __init__(self, root, store, state):
        super().__init__(root, store, state)
        with socket.socket() as available:
            available.bind(('127.0.0.1', 0))
            self.browser_port = available.getsockname()[1]
        self.issuer = 'https://127.0.0.1:' + str(self.browser_port)
        self.oauth_secrets = {key: secrets.token_hex(32) for key in
                              ('introspection-secret', 'identity-service-credential',
                               'mcp-exchange-credential', 'delegation-signing-secret')}

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name == 'auth-service':
            service.setdefault('ports', []).append('127.0.0.1::8082')

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        props['taska.domain.billing-service.port'] = '9090'
        props['taska.domain.tenant-service.port'] = '9090'
        if name == 'auth-service':
            props.update({'taska.b2b.tenant-oauth.enabled': 'true', 'oauth-bridge.enabled': 'true',
                          'oauth-bridge.issuer': self.issuer,
                          'oauth-bridge.resource': 'https://mcp.owned.invalid/mcp',
                          'oauth-bridge.introspection-uri': 'http://127.0.0.1:8082/oauth2/introspect',
                          'oauth-bridge.grant-validation-uri': 'http://127.0.0.1:8082/internal/grants/validate'})
            props.update({'oauth-bridge.' + key: value for key, value in self.oauth_secrets.items()})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.sql('postgres', 'CREATE DATABASE oauth_db;')
        self.edge('api-gateway', 'auth-service',
                  'ru.taska.b2b.v1.TenantOAuthGrantService/ApproveTenantOAuthGrant',
                  'approveTenantOAuthGrant', ['WEB_TENANT'], ['write'])
        for audience, service, method, action, scopes, purpose, mode in [
            ('tenant-service', 'TenantMembershipService', 'BatchValidateMemberships', 'batchValidateMemberships', ['memberships:read'], 'membership', 'BOUND'),
            ('tenant-service', 'PlatformService', 'GetPlatformConfigurationSnapshot', 'getPlatformConfigurationSnapshot', ['read'], 'admin', 'NONE'),
            ('billing-service', 'EntitlementService', 'GetEntitlementSnapshot', 'getEntitlementSnapshot', ['read'], 'billing', 'BOUND'),
            ('billing-service', 'BillingService', 'ReadReferencedPlanVersion', 'readReferencedPlanVersion', ['read', 'catalog:read'], 'billing', 'NONE')]:
            self.edge('auth-service', audience, 'ru.taska.b2b.v1.' + service + '/' + method,
                      action, ['SERVICE'], scopes, purpose, mode)
            self.snapshot['edges'][-1]['serviceIdentities'] = ['auth-service']
        self.refresh()

    def start_applications(self):
        self.startup_dns_retries = []
        for name in self.modules:
            for attempt in range(2):
                self.refresh()
                self.compose('cp', str(self.public / 'trust.json'), name + ':/run/trust/trust.json')
                self.compose('up', '-d', '--no-deps', name, timeout=180)
                try:
                    self.wait_ready('http://' + self.compose('port', name, '8080').strip())
                    break
                except e.Blocked:
                    log = self.compose('logs', '--no-color', '--tail', '120', name)
                    if attempt or 'java.net.UnknownHostException: database' not in log:
                        raise
                    self.startup_dns_retries.append(name)
                    print(json.dumps({'ownedStartupRetry': name, 'reason': 'database DNS'}), flush=True)
                    self.compose('rm', '--stop', '--force', name, timeout=60)
                    self.compose('create', '--no-deps', name, timeout=180)
                    self.compose('cp', str(self.material / 'trust-install'), name + ':/run/trust')

    def prepare(self):
        # Copy under the same build lock before another Maven invocation can replace targets.
        with e.mutex(self.store.build_lock, wait=True):
            e.run_command(['./mvnw', '-B', '-ntp', '-pl', 'oauth-server', '-am', 'package', '-DskipTests'],
                          self.root, 1800, diagnostic_path=self.dir / 'oauth-build-diagnostic.json')
            shutil.copyfile(e.packaged_jar(self.root, 'oauth-server'), self.dir / 'oauth-server.jar')
        super().prepare()
        self.state['jarRevisions']['oauth-server'] = hashlib.sha256((self.dir / 'oauth-server.jar').read_bytes()).hexdigest()
        oauth = self.material / 'oauth-server'
        shutil.copyfile(self.dir / 'oauth-server.jar', oauth / 'app.jar')
        props = {'server.port': '8082', 'spring.application.name': 'oauth-server',
                 'spring.datasource.url': 'jdbc:postgresql://database:5432/oauth_db',
                 'spring.datasource.username': 'taska', 'spring.datasource.password': 'taska',
                 'taska.oauth.issuer': self.issuer,
                 'taska.oauth.resource': 'https://mcp.owned.invalid/mcp',
                 'taska.oauth.dcr-enabled': 'true',
                 'taska.oauth.redirect-uris': 'http://127.0.0.1:6276/oauth/callback',
                 'taska.oauth.tenant-grants': 'true',
                 'taska.oauth.application-connect-uri': 'https://app.owned.invalid/connect',
                 'taska.oauth.introspection-client-id': 'auth-service',
                 'taska.oauth.introspection-secret': self.oauth_secrets['introspection-secret'],
                 'taska.oauth.auth.service-credential': self.oauth_secrets['identity-service-credential'],
                 'taska.oauth.auth.host': 'localhost', 'taska.oauth.auth.port': '9090',
                 'logging.level.org.springframework.security': 'WARN'}
        for key, file in [('ca-certificate', 'ca.crt'), ('certificate', 'tls.crt'), ('private-key', 'tls.key')]:
            props['taska.rpc.tls.' + key] = '/tmp/owned-oauth/' + file
        (oauth / 'application.properties').write_text(''.join(k + '=' + v + '\n' for k, v in props.items()))
        self.compose('cp', str(oauth), 'auth-service:/tmp/owned-oauth')
        # A separate JVM in a container owned by the signed run; cleanup stops both JVMs.
        self.compose('exec', '-T', '-d', 'auth-service', 'sh', '-c',
                     'exec env -i PATH=/opt/java/openjdk/bin:/usr/bin:/bin DEPLOY_ENVIRONMENT=test '
                     'java -Xms64m -Xmx256m -XX:ActiveProcessorCount=2 -jar /tmp/owned-oauth/app.jar '
                     '--spring.config.additional-location=file:/tmp/owned-oauth/application.properties '
                     '>/tmp/owned-oauth.log 2>&1')
        self.oauth_origin = 'http://' + self.compose('port', 'auth-service', '8082').strip()
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            try:
                if e.Http(self.oauth_origin).request('GET', '/actuator/health').status == 200:
                    self.store.save(self.state)
                    return
            except e.Blocked:
                pass
            time.sleep(1)
        self.oauth_diagnostic()
        raise e.Blocked('Owned OAuth AS readiness deadline exceeded')

    def oauth_diagnostic(self):
        e.private_json(self.dir / 'oauth-startup-diagnostic.json',
                       {'log': self.compose('exec', '-T', 'auth-service', 'cat', '/tmp/owned-oauth.log')})

    def scenarios(self):
        actor, clients = self.seed()
        # Native FREE integrations are disabled by default; enable only in this owned database.
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) VALUES('FREE_MCP',2,'BOOLEAN','true',now(),'%s',now());" % actor)
        tenant, owner = clients[0]
        other_tenant, other = clients[1]
        for company, _ in clients:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % company)
        mismatch_actor = self.user('other-oauth@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, mismatch_actor))
        mismatch, _ = self.member_client(tenant, mismatch_actor, 1)
        # Password belongs only to this owned account and never leaves private fixture files.
        password = secrets.token_hex(24)
        password_file = self.material / 'password'
        password_file.write_text(password)
        libraries = self.material / 'password-libs'
        libraries.mkdir(mode=0o700)
        with zipfile.ZipFile(self.dir / 'jars/auth-service.jar') as archive:
            for item in archive.infolist():
                if item.filename.startswith('BOOT-INF/lib/') and ('spring-security-crypto-' in item.filename or 'commons-logging-' in item.filename):
                    (libraries / item.filename.rsplit('/', 1)[1]).write_bytes(archive.read(item))
        helper = self.material / 'OwnedPassword.java'
        helper.write_text('import java.nio.file.*; import org.springframework.security.crypto.bcrypt.BCrypt; '
                          'class OwnedPassword {public static void main(String[] args) throws Exception {'
                          'System.out.print(BCrypt.hashpw(Files.readString(Path.of(args[0])), BCrypt.gensalt()));}}')
        hashed = self.command('java', '--class-path', str(libraries / '*'), str(helper), str(password_file)).strip()
        self.sql('auth_db', "INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo) VALUES('%s','PASSWORD','%s','BCRYPT');" % (actor, hashed))
        fixture = self.material / 'browser.json'
        result = self.dir / 'browser-result.json'
        e.private_json(fixture, {'origin': self.oauth_origin, 'gateway': self.state['origin'],
                                'issuer': self.issuer, 'browserPort': self.browser_port,
                                'tlsKey': str(self.material / 'oauth-server/tls.key'),
                                'tlsCertificate': str(self.material / 'oauth-server/tls.crt'),
                                'actor': actor, 'tenant': tenant, 'otherTenant': other_tenant,
                                'owner': owner.token, 'other': other.token, 'mismatch': mismatch.token,
                                'email': 'owned@harness.invalid', 'password': password,
                                'introspectionSecret': self.oauth_secrets['introspection-secret'],
                                'output': str(result)})
        try:
            output = e.run_command(['node', str(self.root / 'scripts/harness/tenant_oauth_browser.js'), str(fixture)],
                                   self.root, 240, diagnostic_path=self.dir / 'oauth-browser-diagnostic.json')
            browser = json.loads(output.strip())
            private = json.loads(result.read_text())
            grant = str(uuid.UUID(private['grant']))
            count = self.sql('auth_db', 'SELECT count(*) FROM taska.oauth_grant_approvals;').strip()
            e.require(count == '1', 'Denied/replayed/other-account requests forked approval state')
            e.require(self.sql('auth_db', "SELECT count(*) FROM taska.oauth_grant_approvals a JOIN taska.integration_grants g ON g.id=a.grant_id WHERE a.grant_id='%s' AND a.claimed_at IS NOT NULL AND g.tenant_id='%s';" % (grant, tenant)).strip() == '1', 'Final grant was not claimed for the selected company')
            return {'scenario': 'tenant-oauth-consent', **browser, 'approvalStatePreserved': 'PASS',
                    'ownedStartupDnsRetries': self.startup_dns_retries,
                    'realServices': list(self.modules) + ['oauth-server'],
                    'limitation': 'TAS-544 picker contract only; no external MCP client or shared stage'}
        finally:
            self.oauth_diagnostic()


def consent_store(root):
    checkout = hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16]
    return e.StateStore(root, artifact_directory=Path(tempfile.gettempdir()).resolve() / ('taska-tenant-consent-' + checkout))


if __name__ == '__main__':
    t.main(local_cls=TenantOAuthConsentLocal, description=__doc__, scenario='tenant-oauth-consent',
           store_factory=consent_store)
