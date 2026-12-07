"""TAS-536: 15 ready REST operations on seven owned applications with real managed trust.

PAID provisioning is real; FREE eligibility remains fail-closed without its separate
identity/KMS/purpose adapters. No shared environment or payment provider is used.
"""
import base64
import json
import secrets
import hashlib
import tempfile
from pathlib import Path
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from project_deletion_e2e import ProjectDeletionLocal
from tenant_rename_e2e import TenantRenameLocal


class TenantManagementLocal(ProjectDeletionLocal):
    user = TenantRenameLocal.user
    web_client = TenantRenameLocal.web_client

    def start_applications(self):
        self.startup_dns_retries = []
        for name in ('auth-service', 'tenant-service', 'billing-service', 'project-service',
                     'workflow-service', 'issue-service', 'api-gateway'):
            for attempt in range(2):
                self.refresh()
                self.compose('cp', str(self.public / 'trust.json'), name + ':/run/trust/trust.json')
                self.compose('up', '-d', '--no-deps', name, timeout=180)
                try:
                    self.wait_ready('http://' + self.compose('port', name, '8080').strip())
                    break
                except e.Blocked:
                    # Docker Desktop can briefly fail its own service DNS after network creation.
                    # Retry only this observed infrastructure failure, once, on owned containers.
                    log = self.compose('logs', '--no-color', '--tail', '120', name)
                    if attempt or 'java.net.UnknownHostException: database' not in log:
                        raise
                    self.startup_dns_retries.append(name)
                    print(json.dumps({'ownedStartupRetry': name, 'reason': 'database DNS'}), flush=True)
                    time.sleep(3)
                    # Restarting reuses the failed network endpoint. Recreate only this owned
                    # container and restore its read-only trust files before the next attempt.
                    self.compose('rm', '--stop', '--force', name, timeout=60)
                    self.compose('create', '--no-deps', name, timeout=180)
                    self.compose('cp', str(self.material / 'trust-install'), name + ':/run/trust')

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'api-gateway':
            props['taska.rpc.trust.billing-port'] = '9090'
        if name == 'billing-service':
            env['BILLING_CATALOG_CURSOR_KEY'] = base64.b64encode(secrets.token_bytes(32)).decode()

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'auth-service',
                  'ru.taska.profile.v1.ProfileService/GetUserDetailsByIds', 'getUserDetailsByIds',
                  ['WEB_TENANT'], ['read', 'write'])
        self.edge('billing-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        global_scopes = ['tenants:select', 'tenants:create', 'account:read', 'account:write']
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], global_scopes, mode='NONE')
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['read', 'write'])
        for method, action in [('CreateTenantSession', 'createTenantSession'),
                               ('RevokeTenantSession', 'revokeTenantSession')]:
            self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AuthSessionService/' + method,
                      action, ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        for method, action, scope in [('CreateTenant', 'createTenant', 'tenants:create'),
                                     ('GetTenantOperation', 'getTenantOperation', 'tenants:select'),
                                     ('CancelTenantCreation', 'cancelTenantCreation', 'tenants:create'),
                                     ('ListTenants', 'listTenants', 'tenants:select')]:
            self.edge('api-gateway', 'tenant-service', 'ru.taska.b2b.v1.TenantService/' + method,
                      action, ['WEB_GLOBAL'], [scope], mode='NONE')
        for method, action in [('GetTenant', 'getTenant'), ('CancelTenantCreation', 'cancelTenantCreation'),
                               ('ListTenantMembers', 'listTenantMembers'), ('SetTenantMemberRole', 'setTenantMemberRole'),
                               ('SetTenantMemberState', 'setTenantMemberState'), ('RemoveTenantMember', 'removeTenantMember'),
                               ('LeaveTenant', 'leaveTenant'), ('GetTenantQuotas', 'getTenantQuotas')]:
            self.edge('api-gateway', 'tenant-service', 'ru.taska.b2b.v1.TenantService/' + method,
                      action, ['WEB_TENANT', 'USER_PAT'], ['read', 'write'])
        self.edge('api-gateway', 'issue-service', 'ru.taska.b2b.v1.ProjectQuotaReadService/GetProjectTaskQuota',
                  'getProjectTaskQuota', ['WEB_TENANT'], ['read'])
        self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/GetEntitlement',
                  'getEntitlement', ['WEB_TENANT'], ['read'])
        self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/ListBillingPlans',
                  'listBillingPlans', ['SERVICE'], ['read'], 'billing', 'NONE')
        self.edge('tenant-service', 'billing-service', 'ru.taska.b2b.v1.BillingService/ResolvePublishedPlan',
                  'resolvePublishedPlan', ['SERVICE'], ['read', 'catalog:resolve'], 'billing', 'NONE')
        for audience, service, method, action in [
                ('tenant-service', 'TenantProvisioningService', 'ResumeTenantProvisioning', 'provisionTenant'),
                ('workflow-service', 'WorkflowProvisioningService', 'ProvisionTenantWorkflow', 'provisionTenantWorkflow'),
                ('billing-service', 'BillingProvisioningService', 'InitializeSubscription', 'initializeSubscription')]:
            self.edge('tenant-service', audience, 'ru.taska.b2b.v1.' + service + '/' + method, action,
                      ['SERVICE'], ['write', 'provisioning:write'], 'provisioning')
        self.edge('tenant-service', 'issue-service', 'ru.taska.b2b.v1.ProjectQuotaReadService/GetTenantTaskQuotaSummary',
                  'getTenantTaskQuotaSummary', ['SERVICE'], ['read'], 'billing')
        self.refresh()

    def global_client(self, actor):
        client = self.web_client(actor)
        encoded = client.token.split('.')[1]
        claims = json.loads(base64.urlsafe_b64decode(encoded + '=' * (-len(encoded) % 4)))
        claims['scopes'] = ['tenants:select', 'tenants:create', 'account:read', 'account:write']
        b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b'=')
        data = b64(e.canonical({'alg': 'EdDSA', 'kid': 'owned-access', 'typ': 'JWT'})) + b'.' + b64(e.canonical(claims))
        source, signature = self.material / 'global-input', self.material / 'global-signature'
        source.write_bytes(data)
        self.command('java', str(self.root / 'scripts/harness/RpcFixtureKey.java'), 'sign',
                     str(self.material / 'auth-service/jwt.pem'), str(source), str(signature))
        client.token = (data + b'.' + b64(signature.read_bytes())).decode()
        client.timeout = 60
        return client

    @staticmethod
    def same_session_receipt(replay, original):
        # expiresIn is remaining time, so an idempotent retry may cross a second boundary.
        return ({k: v for k, v in replay.items() if k != 'expiresIn'}
                == {k: v for k, v in original.items() if k != 'expiresIn'}
                and 0 < replay['expiresIn'] <= original['expiresIn'])

    @staticmethod
    def headers(version=None):
        headers = {'Idempotency-Key': str(uuid.uuid4())}
        if version is not None:
            headers['If-Match'] = '"' + str(version) + '"'
        return headers

    def scenarios(self):
        initial = e.ASSERTIONS
        actor, clients = self.seed()
        tenant, owner = clients[0]
        foreign, other = clients[1]
        for company, client in clients:
            client.timeout = 60
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % company)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % company)
        root = '/api/v1/tenants/' + tenant
        global_owner = self.global_client(actor)
        public = e.Http(self.state['origin'])
        public.timeout = 60
        t.wait_protected_read(owner, root, 200)
        plans = public.expect('GET', '/api/v1/billing/plans?limit=1', 200).json()
        e.require(len(plans['items']) == 1 and plans.get('nextCursor'), 'Published catalog pagination missing')
        from urllib.parse import urlencode
        next_page = public.expect('GET', '/api/v1/billing/plans?' + urlencode({'limit': 1, 'cursor': plans['nextCursor']}), 200).json()
        e.require(len(next_page['items']) == 1 and next_page['items'][0]['id'] != plans['items'][0]['id'], 'Catalog cursor repeated a plan')
        public.expect('GET', '/api/v1/billing/plans?limit=0', 400)

        selection_key = self.headers()
        selected = global_owner.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, selection_key).json()
        replay = global_owner.expect('POST', '/api/v1/auth/tenant-sessions', 201, {'tenantId': tenant}, selection_key).json()
        e.require(self.same_session_receipt(replay, selected) and selected['tenantId'] == tenant, 'Selection replay changed credentials')
        selected_client = e.Http(self.state['origin'], selected['accessToken'])
        selected_client.expect('GET', root + '/members', 200)
        refresh_key = self.headers()
        refreshed = public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                                  {'refreshToken': selected['refreshToken']}, refresh_key).json()
        e.require(self.same_session_receipt(public.expect('POST', '/api/v1/auth/web-sessions/refresh', 200,
                               {'refreshToken': selected['refreshToken']}, refresh_key).json(), refreshed),
                  'Refresh retry changed rotation receipt')
        e.Http(self.state['origin'], refreshed['accessToken']).expect('GET', root + '/members', 200)
        global_owner.expect('DELETE', '/api/v1/auth/tenant-sessions/' + selected['sessionId'], 204, headers=self.headers())
        denied = e.Http(self.state['origin'], refreshed['accessToken']).request('GET', root + '/members')
        e.require(denied.status in (401, 403) and denied.json().get('details', {}).get('code'), 'Revoked session remained usable or lost machine code')
        outsider = self.global_client(self.user('management-outsider@harness.invalid'))
        outsider.expect('POST', '/api/v1/auth/tenant-sessions', 404, {'tenantId': tenant}, self.headers())

        before = self.sql('tenant_db', 'SELECT count(*) FROM taska.tenants;').strip()
        global_owner.expect('POST', '/api/v1/tenants', 503,
                            {'name': 'FREE requires policy providers', 'planVersionId': '00000000-0000-8000-8000-000000000001'}, self.headers())
        e.require(self.sql('tenant_db', 'SELECT count(*) FROM taska.tenants;').strip() == before,
                  'Unavailable FREE eligibility changed company state')
        creation_key = self.headers()
        body = {'name': 'Owned PAID creation', 'planVersionId': '00000000-0000-8000-8000-000000000002'}
        created = global_owner.expect('POST', '/api/v1/tenants', 202, body, creation_key).json()
        retried = global_owner.expect('POST', '/api/v1/tenants', 202, body, creation_key).json()
        company, operation = created['tenant']['id'], created['operation']['id']
        e.require(retried['tenant']['id'] == company and retried['operation']['id'] == operation
                  and created['tenant']['creationOperationId'] == operation
                  and created['tenant']['creationKind'] == 'PAID'
                  and created['tenant']['planVersionId'] == body['planVersionId'], 'Creation identity/projection changed')
        operation_url = '/api/v1/tenants/' + company + '/operations/' + operation
        outsider.expect('GET', operation_url, 404)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            result = global_owner.expect('GET', operation_url, 200).json()
            if result['state'] == 'SUCCEEDED':
                break
            time.sleep(2)
        else:
            raise e.Failure('Native PAID provisioning did not succeed')
        row = self.sql('tenant_db', "SELECT lifecycle||':'||version FROM taska.tenants WHERE id='%s';" % company).strip()
        e.require(row.startswith('AWAITING_PAYMENT:'), 'PAID creation activated without payment')
        listed_creation = next(item for item in global_owner.expect('GET', '/api/v1/tenants', 200).json()['items'] if item['id'] == company)
        e.require(listed_creation['creationOperationId'] == operation
                  and listed_creation['planVersionId'] == body['planVersionId']
                  and listed_creation['creationKind'] == 'PAID', 'Company list lost creation fields')
        cancel_key = self.headers(listed_creation['version'])
        cancelled = global_owner.expect('POST', '/api/v1/tenants/' + company + '/cancel-creation', 200,
                                        {'confirmed': True}, cancel_key).json()
        e.require(cancelled['lifecycle'] == 'OWNER_CANCELLED', 'Cancellation did not close creation')
        e.require(global_owner.expect('POST', '/api/v1/tenants/' + company + '/cancel-creation', 200,
                                      {'confirmed': True}, cancel_key).json() == cancelled, 'Cancel replay changed result')

        member_id = self.user('management-member@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member_id))
        member, _ = self.member_client(tenant, member_id, 1)
        member_url = root + '/members/' + member_id
        listed = owner.expect('GET', root + '/members', 200).json()
        membership = next(item for item in listed['items'] if item['userId'] == member_id)
        before = self.sql('tenant_db', "SELECT row_to_json(m)::text FROM taska.tenant_memberships m WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member_id)).strip()
        other.expect('PATCH', member_url + '/role', 403, {'role': 'TENANT_ADMIN'}, self.headers(membership['version']))
        member.expect('PATCH', member_url + '/role', 403, {'role': 'TENANT_ADMIN'}, self.headers(membership['version']))
        owner.expect('PATCH', member_url + '/role', 428, {'role': 'TENANT_ADMIN'}, self.headers())
        e.require(self.sql('tenant_db', "SELECT row_to_json(m)::text FROM taska.tenant_memberships m WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member_id)).strip() == before, 'Denied member mutations changed state')
        role_key = self.headers(membership['version'])
        promoted = owner.expect('PATCH', member_url + '/role', 200, {'role': 'TENANT_ADMIN'}, role_key).json()
        e.require(owner.expect('PATCH', member_url + '/role', 200, {'role': 'TENANT_ADMIN'}, role_key).json() == promoted, 'Role replay changed version')
        suspended = owner.expect('PATCH', member_url + '/state', 200, {'state': 'SUSPENDED'}, self.headers(promoted['version'])).json()
        e.require(suspended['state'] == 'SUSPENDED', 'Suspension missing')
        e.require(member.request('GET', root + '/members').status in (401, 403), 'Suspension left old credentials active')
        active = owner.expect('PATCH', member_url + '/state', 200, {'state': 'ACTIVE'}, self.headers(suspended['version'])).json()
        owner.expect('DELETE', member_url, 202, headers=self.headers(active['version']))
        leaver_id = self.user('management-leaver@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, leaver_id))
        leaver, _ = self.member_client(tenant, leaver_id, 1)
        leaver.expect('POST', root + '/leave', 202, {'confirmed': True}, self.headers())
        e.require(self.sql('tenant_db', "SELECT status FROM taska.tenant_memberships WHERE tenant_id='%s' AND user_id='%s';" % (tenant, leaver_id)).strip() == 'REMOVED', 'Leave did not remove membership')

        project = owner.expect('POST', '/api/v1/projects', 201, {'projectKey': 'MGT', 'name': 'Owned management project'}, self.headers()).json()
        self.ready_workflow(owner, project['id'])
        quotas = owner.expect('GET', root + '/quotas', 200).json()
        e.require({item['kind'] for item in quotas['quotas']} == {'SEAT', 'PROJECT', 'STORAGE_BYTES'}
                  and all('projectId' not in item for item in quotas['quotas']), 'Aggregate leaked project quota or identifiers')
        observer_id = self.user('management-observer@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, observer_id))
        observer, _ = self.member_client(tenant, observer_id, 1, ['read'])
        aggregate = observer.expect('GET', root + '/quotas', 200).json()
        e.require(all('projectId' not in item for item in aggregate['quotas']), 'Member aggregate exposed project identities')
        observer.expect('GET', root + '/projects/' + project['id'] + '/task-quota', 404)
        observer.expect('GET', root + '/billing/entitlement', 200)
        other.expect('GET', root + '/quotas', 403)
        task_quota = owner.expect('GET', root + '/projects/' + project['id'] + '/task-quota', 200).json()
        e.require(task_quota['kind'] == 'TASK_LIFETIME' and task_quota['projectId'] == project['id'], 'Project quota scope changed')
        other.expect('GET', root + '/projects/' + project['id'] + '/task-quota', 403)
        entitlement = owner.expect('GET', root + '/billing/entitlement', 200).json()
        e.require(entitlement['tenantId'] == tenant, 'Entitlement scope changed')
        deletion = owner.expect('POST', root + '/projects/' + project['id'] + '/deletion', 202,
                                {'confirmed': True, 'confirmedProjectKey': 'MGT'}, self.headers(project['version'])).json()
        observed = owner.expect('GET', root + '/operations/' + deletion['id'], 200).json()
        e.require(observed['type'] == 'PROJECT_DELETE' and observed['resourceId'] == project['id'], 'Shared operation route broke project deletion')
        return {'scenario': 'tenant-management', 'ready15RestOperations': 'PASS', 'sessionsAndRefresh': 'PASS',
                'ownedStartupDnsRetries': self.startup_dns_retries,
                'paidCreationAndCancellation': 'PASS', 'freeUnavailableStatePreserved': 'PASS',
                'membershipAndVersionGuards': 'PASS', 'quotaCatalogEntitlement': 'PASS',
                'projectDeleteCompatibility': 'PASS', 'testCount': e.ASSERTIONS - initial}


def management_store(root):
    checkout = hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-tenant-management-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(local_cls=TenantManagementLocal, description=__doc__, scenario='tenant-management',
           store_factory=management_store)
