"""TAS-495: owned seven-service REST/mTLS quota admission and preserved state."""
import json
import time
import urllib.request
import uuid

import e2e as e
import trusted_rpc_e2e as t
from attachment_upload_e2e import AttachmentUploadLocal
from issue_subresources_e2e import KeyedHttp


class VersionedHttp(KeyedHttp):
    def request(self, method, path, body=None, headers=None):
        if method == 'PATCH':
            current = self.client.expect('GET', path, 200).json()
            headers = {'If-Match': str(current['issue']['version']), **(headers or {})}
        return super().request(method, path, body, headers)


class IssueCapabilitiesLocal(AttachmentUploadLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('issue-service', 'auth-service', 'ru.taska.b2b.v1.ProjectDirectoryService/Profiles',
                  'readProjectProfiles', ['SERVICE'], ['memberships:read', 'profiles:read'], 'membership')
        self.refresh()

    def domain_state(self, tenant):
        tables = ('issues', 'issue_history', 'outbox_events', 'issue_comments', 'issue_worklogs',
                  'issue_labels', 'issue_watchers', 'issue_links', 'attachment_uploads', 'issue_attachments')
        return self.sql('issue_db', 'SELECT jsonb_build_array(' + ','.join(
            "(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY to_jsonb(x)::text),'[]') FROM taska.%s x WHERE tenant_id='%s')" % (table, tenant)
            for table in tables) + ');').strip()

    def scenarios(self):
        actor, clients = self.seed()
        fixtures = []
        for tenant, client in clients:
            client.timeout = 120
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % tenant)
            t.wait_protected_read(client, '/api/v1/projects/' + str(uuid.uuid4()), 404)
            project = client.expect('POST', '/api/v1/projects', 201,
                {'projectKey': 'CAP', 'name': 'Owned quota guard'}, {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
            workflow = self.ready_workflow(client, project)['items'][0]['workflow']
            body = {'issueType': 'TASK', 'summary': 'Owned quota issue', 'priority': 'MEDIUM', 'description': 'Owned acceptance fixture'}
            issue = client.expect('POST', '/api/v1/projects/' + project + '/issues', 201, body,
                                  {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
            target = client.expect('POST', '/api/v1/projects/' + project + '/issues', 201, body,
                                   {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
            fixtures.append((tenant, VersionedHttp(client), project, issue, target, workflow))
        tenant, owner, project, issue, target, workflow = fixtures[0]
        other_tenant, other, other_project, other_issue, _, _ = fixtures[1]
        # Revoke only our fixture's internal quota edge, retaining the actual user's ACL.
        original_edges = self.snapshot['edges']
        before_source_failure = self.domain_state(other_tenant)
        try:
            with self.lock:
                self.snapshot['edges'] = [edge for edge in original_edges
                    if edge['rpc'] != 'ru.taska.b2b.v1.ContentQuotaService/GetContentStorageQuota']
            self.refresh()
            failure = other.expect('PATCH', '/api/v1/issues/' + other_issue, 503,
                                   {'summary': 'Missing current quota source'}).json()
            e.require(failure.get('details', {}).get('code') in ('DEPENDENCY_UNAVAILABLE', 'CONTENT_QUOTA_UNAVAILABLE')
                      or failure.get('message') == 'CONTENT_QUOTA_UNAVAILABLE',
                      'Missing quota source lost its dependency failure')
            e.require(self.domain_state(other_tenant) == before_source_failure, 'Missing source changed state')
        finally:
            with self.lock:
                self.snapshot['edges'] = original_edges
            self.refresh()
        other.expect('PATCH', '/api/v1/issues/' + other_issue, 200, {'summary': 'Quota source restored'})
        path = '/api/v1/projects/' + project + '/issues/' + issue
        upload_path = path + '/attachments/'
        upload_body = {'fileName': 'owned.txt', 'contentType': 'text/plain', 'sizeBytes': 10}
        upload_key = {'Idempotency-Key': str(uuid.uuid4())}
        accepted = owner.expect('POST', upload_path + 'upload-url', 200, upload_body, upload_key).json()
        request = urllib.request.Request(accepted['uploadUrl'], data=b'0123456789', method='PUT', headers={'Content-Type': 'text/plain'})
        with urllib.request.urlopen(request, timeout=30) as response:
            e.require(response.status // 100 == 2, 'Owned signed PUT failed')
        self.sql('issue_db', "UPDATE taska.project_counters SET lifetime_created=50 WHERE tenant_id='%s' AND project_id='%s';" % (tenant, project))
        owner.expect('PATCH', '/api/v1/issues/' + issue, 200, {'summary': 'Allowed at exactly fifty'})
        owner.expect('POST', path + '/comments', 200, {'body': 'Allowed at exactly fifty'})
        todo = next(s['id'] for s in workflow['statuses'] if s['statusKey'] == 'TODO')
        transition = next(x['id'] for x in workflow['transitions'] if x['fromStatusId'] == todo)
        owner.expect('PUT', '/api/v1/issues/' + issue + '/transition/' + transition, 200, {})
        before = self.domain_state(tenant)
        denied = owner.expect('POST', '/api/v1/projects/' + project + '/issues', 422,
            {'issueType': 'TASK', 'summary': 'Denied at fifty', 'priority': 'MEDIUM', 'description': 'Owned acceptance fixture'})
        e.require((denied.header('Content-Type') or '').startswith('application/problem+json')
                  and denied.json()['code'] == 'QUOTA_EXCEEDED'
                  and denied.json()['details']['quotaKind'] == 'TASK_LIFETIME', 'Exact fifty lost create quota refusal')
        e.require(self.domain_state(tenant) == before, 'Denied create changed domain state')
        label = owner.expect('POST', '/api/v1/projects/' + project + '/labels', 201,
                             {'name': 'Owned guard label', 'color': '#112233'}).json()['id']
        # Synthetic immutable ledger fixture: not a real materialized file, no shared data.
        operation, resource = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('tenant_db', "INSERT INTO taska.quota_effects(tenant_id,operation_id,resource,scope_id,effect_kind,amount,resource_id,owner_version,applied_at) VALUES('%s','%s','STORAGE_BYTES','%s','COMMIT',9223372036854770000,'%s',1,now());" % (tenant, operation, tenant, resource))
        mutations = [
            ('PATCH', '/api/v1/issues/' + issue, {'summary': 'Denied excess'}),
            ('DELETE', '/api/v1/issues/' + issue, None),
            ('PUT', '/api/v1/issues/' + issue + '/assignee', {'assigneeId': actor}),
            ('PUT', '/api/v1/issues/' + issue + '/transition/' + transition, {}),
            ('POST', path + '/comments', {'body': 'Denied excess'}),
            ('POST', path + '/worklogs', {'spentMinutes': 1, 'workDate': '2026-01-01', 'comment': 'Owned refusal'}),
            ('POST', path + '/labels', {'labelId': label}),
            ('PUT', path + '/watchers/me', None),
            ('POST', '/api/v1/issues/' + issue + '/links', {'targetIssueId': target, 'linkType': 'BLOCKS'}),
            ('POST', upload_path + 'upload-url', upload_body)]
        before = self.domain_state(tenant)
        for method, url, body in mutations:
            result = owner.expect(method, url, 403, body).json()
            e.require(result['details']['code'] == 'READ_ONLY' and result['details']['reason'] == 'OVER_QUOTA',
                      'Quota guard did not return current OVER_QUOTA for ' + method)
        self.probe(owner.client, actor, tenant, project, mode='denyWrite', issue=issue)
        e.require(self.domain_state(tenant) == before, 'Quota refusals changed issue/history/outbox/metadata/upload state')
        other.expect('PATCH', '/api/v1/issues/' + other_issue, 200, {'summary': 'Independent company allowed'})
        # Existing accepted upload can finish when only the new-upload flag changes.
        self.sql('tenant_db', "INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at) VALUES('ATTACHMENT_UPLOAD',2,'BOOLEAN','false',now(),'%s',now());" % actor)
        owner.expect('POST', upload_path + 'upload-url', 403, upload_body, upload_key)
        confirm = {'objectKey': accepted['objectKey'], 'fileName': 'owned.txt', 'contentType': 'text/plain'}
        attachment = owner.expect('POST', upload_path + 'confirm', 201, confirm).json()
        e.require(owner.expect('POST', upload_path + 'confirm', 201, confirm).json() == attachment, 'Accepted confirm duplicated')
        owner.expect('DELETE', upload_path + attachment['id'], 403)
        # Resolve only the synthetic storage cause, retaining an independent owner pause.
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,reason_code,created_at) VALUES('%s','OWNER_PAUSE','%s',true,1,'OWNED_FIXTURE',now());UPDATE taska.tenants SET restriction_version=restriction_version+1 WHERE id='%s';INSERT INTO taska.quota_effects(tenant_id,operation_id,resource,scope_id,effect_kind,amount,resource_id,owner_version,applied_at) VALUES('%s','%s','STORAGE_BYTES','%s','RELEASE_USAGE',9223372036854770000,'%s',2,now());" % (tenant, tenant, tenant, tenant, operation, tenant, resource))
        refusal = owner.expect('PATCH', '/api/v1/issues/' + issue, 403, {'summary': 'Still paused'})
        e.require(refusal.json()['details']['reason'] == 'OWNER_PAUSE'
                  and (refusal.header('Content-Type') or '').startswith('application/json'),
                  'Clearing storage removed independent pause or changed the edit contract')
        before = self.domain_state(tenant)
        paused = owner.expect('POST', '/api/v1/projects/' + project + '/issues', 403,
            {'issueType': 'TASK', 'summary': 'Denied while paused', 'priority': 'MEDIUM', 'description': 'Owned acceptance fixture'})
        e.require((paused.header('Content-Type') or '').startswith('application/problem+json')
                  and paused.json()['code'] == 'READ_ONLY'
                  and paused.json()['details']['reason'] == 'OWNER_PAUSE', 'Create did not preserve the pause reason')
        e.require(self.domain_state(tenant) == before, 'Paused create changed domain state')
        self.sql('tenant_db', "UPDATE taska.tenant_restrictions SET active=false,resolved_at=now(),version=version+1 WHERE tenant_id='%s' AND kind='OWNER_PAUSE';UPDATE taska.tenants SET restriction_version=restriction_version+1 WHERE id='%s';" % (tenant, tenant))
        owner.expect('PATCH', '/api/v1/issues/' + issue, 200, {'summary': 'Storage cause cleared'})
        self.sql('issue_db', "UPDATE taska.project_counters SET lifetime_created=51 WHERE tenant_id='%s' AND project_id='%s';" % (tenant, project))
        result = owner.expect('PATCH', '/api/v1/issues/' + issue, 403, {'summary': 'Task excess'}).json()
        e.require(result['details']['reason'] == 'OVER_QUOTA', 'Task excess failed to close content write')
        before = self.domain_state(tenant)
        denied = owner.expect('POST', '/api/v1/projects/' + project + '/issues', 403,
            {'issueType': 'TASK', 'summary': 'Denied above fifty', 'priority': 'MEDIUM', 'description': 'Owned acceptance fixture'})
        e.require((denied.header('Content-Type') or '').startswith('application/problem+json')
                  and denied.json()['code'] == 'READ_ONLY'
                  and denied.json()['details']['reason'] == 'OVER_QUOTA', 'Task excess lost the read-only response')
        e.require(self.domain_state(tenant) == before, 'Read-only create changed domain state')
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE user_id='%s';" % (actor, actor))
        self.probe(owner.client, actor, tenant, project, mode='adminWrite', issue=issue)
        e.require(int(self.sql('issue_db', "SELECT count(*) FROM taska.issue_authorization_audit WHERE tenant_id='%s';" % tenant).strip()) > 0, 'Admin quota bypass lost audit')
        owner.expect('POST', '/api/v1/projects/' + project + '/issues', 201, {'issueType': 'TASK', 'summary': 'Verified admin excess create', 'priority': 'MEDIUM', 'description': 'Owned acceptance fixture'})
        e.require(self.sql('issue_db', "SELECT lifetime_created FROM taska.project_counters WHERE tenant_id='%s' AND project_id='%s';" % (tenant, project)).strip() == '52', 'Admin bypass lost actual usage')
        return {'missingCurrentSource': 'PASS', 'exactFifty': 'PASS', 'storageExcessRestRpc': 'PASS', 'refusalStatePreserved': 'PASS',
                'companyIsolation': 'PASS', 'acceptedConfirmAndDirectDelete': 'PASS',
                'independentCauses': 'PASS', 'taskExcess': 'PASS', 'verifiedAdminAuditAndUsage': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='issue-capabilities', local_cls=IssueCapabilitiesLocal)
