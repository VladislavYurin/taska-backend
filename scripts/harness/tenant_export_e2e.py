"""TAS-372. Private tenant archive, signed source reads, live project ACL, owned S3 and expiry."""
import io
import json
import time
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from attachment_lifecycle_e2e import AttachmentLifecycleLocal


class ExportLocal(AttachmentLifecycleLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'tenant-service':
            props['taska.exports.poll-ms'] = '500'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.'
        for method in ('CreateTenantExport', 'GetTenantExport', 'DownloadTenantExport'):
            self.edge('api-gateway', 'tenant-service', base + 'TenantService/' + method,
                      method[0].lower() + method[1:], ['WEB_TENANT'], ['read', 'write'])
        for audience, method, action, scope in (
                ('tenant-service', 'TenantExportLifecycle/Run', 'runTenantExport', 'export:build'),
                ('project-service', 'ProjectExportService/Scope', 'readExportScope', 'export:read'),
                ('issue-service', 'IssueExportService/Page', 'readExportPage', 'export:read'),
                ('issue-service', 'IssueExportService/Content', 'readExportContent', 'export:read')):
            self.edge('tenant-service', audience, base + method, action, ['SERVICE'], [scope], 'EXPORT_BUILD')
            self.snapshot['edges'][-1]['serviceIdentities'] = ['tenant-service']
        self.refresh()

    def set_export_flag(self, actor, enabled):
        self.sql('tenant_db', """
            INSERT INTO taska.platform_configuration_versions
                (key,version,value_type,value,effective_at,changed_by,created_at)
            SELECT 'EXPORT',max(version)+1,'BOOLEAN','%s'::jsonb,now(),'%s',now()
            FROM taska.platform_configuration_versions WHERE key='EXPORT';
            """ % (str(enabled).lower(), actor))

    def archive(self, client, root, include, headers=None):
        headers = headers or {'Idempotency-Key': str(uuid.uuid4())}
        body = {'format': 'JSON_ZIP', 'includeAttachments': include}
        job = self.positive(client, 'POST', root, 202, body, headers).json()
        path = root + '/' + job['id']
        deadline = time.monotonic() + 120
        while job['state'] in ('QUEUED', 'RUNNING') and time.monotonic() < deadline:
            time.sleep(1)
            job = self.positive(client, 'GET', path, 200).json()
        e.require(job['state'] == 'READY', 'Export not ready, state ' + job['state'])
        replay = self.positive(client, 'POST', root, 202, body, headers).json()
        e.require(replay == job and job['downloadPath'] == path + '/content', 'Retry changed archive or expiry')
        response = self.positive(client, 'GET', path + '/content', 200)
        e.require(len(response.body) == int(job['sizeBytes']) and
                  'no-store' in response.headers.get('Cache-Control', ''), 'Wrong size or cache policy')
        return job, zipfile.ZipFile(io.BytesIO(response.body))

    def scenarios(self):
        actor, clients = self.seed()
        self.object_probe('seed')
        fixtures = []
        for tenant, client in clients:
            client.timeout = 120
            project, issue = str(uuid.uuid4()), str(uuid.uuid4())
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by) VALUES('%s','%s','LFC','Owned lifecycle','%s');" % (tenant, project, actor))
            self.sql('issue_db', "INSERT INTO taska.project_counters(tenant_id,project_id,next_issue_number,lifetime_created) VALUES('%s','%s',2,1);INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) VALUES('%s','%s','%s',1,'LFC-1','TASK','Owned lifecycle','TODO','MEDIUM','%s');" % (tenant, project, tenant, issue, project, actor))
            t.wait_protected_read(client, '/api/v1/projects/' + project, 200)
            t.wait_protected_read(client, '/api/v1/issues/' + issue, 200)
            fixtures.append((tenant, client, project, issue, '/api/v1/projects/' + project + '/issues/' + issue + '/attachments/'))
        tenant, owner, project, issue, path = fixtures[0]
        other_tenant, other, other_project, other_issue, other_path = fixtures[1]
        foreign = self.upload_file(other, other_path, b'other-tenant')
        content = b'private-workspace' * 18000
        file = self.upload_file(owner, path, content)
        extra = str(uuid.uuid4())
        self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by,admission_state) "
                 "VALUES('%s','%s','HDN','Restricted','%s','OPEN');" % (tenant, extra, actor))
        member = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','lifecycle-member@harness.invalid','Owned member','ACTIVE','USER');" % member)
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member))
        self.sql('project_db', "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','VIEWER','%s',1);" % (tenant, project, member, actor))
        viewer, _ = self.member_client(tenant, member, 1)
        viewer.timeout = 120
        removed = str(uuid.uuid4())
        self.sql('auth_db', "UPDATE taska.users SET display_name='Удалённый пользователь' WHERE id='%s';"
                 "INSERT INTO taska.users(id,email,display_name,status,account_deleted_at)"
                 " VALUES('%s','removed-export@harness.invalid','Прежнее имя','BLOCKED',now());"
                 % (member, removed))
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)"
                 " VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, removed))
        self.sql('project_db', "INSERT INTO taska.project_members"
                 "(tenant_id,project_id,user_id,role,added_by,root_membership_version)"
                 " VALUES('%s','%s','%s','VIEWER','%s',1);" % (tenant, project, removed, actor))
        project_path = '/api/v1/projects/' + project
        for endpoint in ('/members', '/context'):
            response = owner.expect('GET', project_path + endpoint, 200).json()
            members = {row['userId']: row for row in response['members']}
            e.require(members[member]['displayName'] == members[removed]['displayName'] == 'Удалённый пользователь'
                      and 'deleted' not in members[member] and members[removed].get('deleted') is True
                      and not members[removed].get('email') and not members[removed].get('avatar'),
                      'REST участников не отличил удалённый аккаунт от совпавшего имени')
        self.sql('project_db', "DELETE FROM taska.project_members WHERE tenant_id='%s'"
                 " AND project_id='%s' AND user_id='%s';" % (tenant, project, removed))
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='REMOVED',removed_at=now()"
                 " WHERE tenant_id='%s' AND user_id='%s';" % (tenant, removed))
        self.sql('issue_db', "INSERT INTO taska.issue_comments"
                 "(id,tenant_id,issue_id,project_id,author_user_id,body,created_at,updated_at,version)"
                 " VALUES(gen_random_uuid(),'%s','%s','%s','%s','Действующий автор',now(),now(),1),"
                 "(gen_random_uuid(),'%s','%s','%s','%s','Удалённый автор',now(),now(),1);"
                 % (tenant, issue, project, member, tenant, issue, project, removed))
        root = '/api/v1/tenants/' + tenant + '/exports'
        jobs_before = self.sql('tenant_db', 'SELECT count(*) FROM taska.tenant_exports;')
        self.set_export_flag(actor, False)
        refusal = owner.expect('POST', root, 403, {'format': 'JSON_ZIP', 'includeAttachments': True},
                               {'Idempotency-Key': str(uuid.uuid4())}).json()
        e.require(refusal['code'] == 'CAPABILITY_DISABLED' and refusal['details']['disabledFlags'] == 'EXPORT'
                  and self.sql('tenant_db', 'SELECT count(*) FROM taska.tenant_exports;') == jobs_before,
                  'Отказ экспорта потерял причину или создал задачу')
        self.set_export_flag(actor, True)
        original_key = {'Idempotency-Key': str(uuid.uuid4())}
        full, archive = self.archive(owner, root, True, original_key)
        self.set_export_flag(actor, False)
        replay = owner.expect('POST', root, 202, {'format': 'JSON_ZIP', 'includeAttachments': True},
                              original_key).json()
        e.require(replay == full and int(self.sql('tenant_db', 'SELECT count(*) FROM taska.tenant_exports;'))
                  == int(jobs_before) + 1,
                  'Выключение экспорта изменило результат повтора или создало вторую задачу')
        self.set_export_flag(actor, True)
        meta = json.loads(archive.read('manifest.json'))
        e.require(set(meta['projects']) == {project, extra} and meta['tenantId'] == tenant, 'Tenant admin scope')
        prefix = project + '/issues/' + issue + '/'
        exported = json.loads(archive.read(prefix + 'issue.json'))
        e.require(exported['id'] == issue, 'Missing owned issue')
        comments = {row['authorId']: row for row in exported['comments']}
        e.require('author' not in comments[member]
                  and comments[member]['body'] == 'Действующий автор'
                  and comments[removed]['author'] == 'Удалённый пользователь'
                  and comments[removed]['body'] == 'Удалённый автор'
                  and 'Прежнее имя' not in str(comments[removed]),
                  'Экспорт спутал совпавшее имя с удалением или изменил комментарий')
        e.require(archive.read(prefix + 'attachments/' + file['id'] + '.bin') == content, 'Wrong file ranges')
        e.require(all(other_project not in p and foreign['id'] not in p for p in archive.namelist()),
                  'Foreign project or attachment')
        viewer.expect('GET', full['downloadPath'], 404)
        limited, archive = self.archive(viewer, root, False)
        e.require(json.loads(archive.read('manifest.json'))['projects'] == [project] and
                  not any('/attachments/' in name for name in archive.namelist()), 'Member scope')
        self.sql('project_db', "DELETE FROM taska.project_members WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';"
                 % (tenant, project, member))
        viewer.expect('GET', limited['downloadPath'], 403)
        self.sql('tenant_db', "UPDATE taska.tenant_exports SET ready_at=now()-interval '25 hours',"
                 "expires_at=now()-interval '1 hour' WHERE id='%s';" % full['id'])
        expired = owner.expect('GET', root + '/' + full['id'], 200).json()
        e.require(expired['state'] == 'EXPIRED' and 'downloadPath' not in expired, 'Expired path')
        owner.expect('GET', full['downloadPath'], 404)
        owner.expect('GET', path + file['id'] + '/download-url', 200)
        return {'tenantIsolation': 'PASS', 'rootAndProjectAcl': 'PASS', 'revokedAccess': 'PASS',
                'privateVersionedFile': 'PASS', 'expiryPreservesSource': 'PASS', 'idempotency': 'PASS',
                'disabledFlagRefusal': 'PASS', 'disabledFlagReplay': 'PASS', 'deletedAuthorIdentity': 'PASS',
                'deletedProjectMemberIdentity': 'PASS'}


if __name__ == '__main__':
    t.main(scenario='tenant-export', local_cls=ExportLocal)
