"""TAS-364: links REST, текущие primary ACL и собственные native PostgreSQL fixtures."""
import uuid
from concurrent.futures import ThreadPoolExecutor

import e2e as e
import trusted_rpc_e2e as t
from issue_metadata_e2e import IssueMetadataLocal


class IssueLinksLocal(IssueMetadataLocal):
    def link_state(self, tenant):
        return self.sql('issue_db', "SELECT jsonb_build_object('issues',(SELECT jsonb_agg(jsonb_build_array(id,version,updated_at,deleted_at) ORDER BY id) FROM taska.issues WHERE tenant_id='%s'),'links',(SELECT jsonb_agg(to_jsonb(l) ORDER BY id) FROM taska.issue_links l WHERE tenant_id='%s'),'history',(SELECT count(*) FROM taska.issue_history WHERE tenant_id='%s'),'outbox',(SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s'),'audit',(SELECT count(*) FROM taska.issue_authorization_audit WHERE tenant_id='%s'));" % ((tenant,) * 5)).strip()

    def scenarios(self):
        actor, clients = self.seed()
        fixtures = []
        for tenant, client in clients:
            client.timeout = 60
            project = str(uuid.uuid4())
            issues = [str(uuid.uuid4()) for _ in range(3)]
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by,admission_state) VALUES('%s','%s','LINK','Owned links','%s','OPEN');INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','ADMIN','%s',1);" % (tenant, project, actor, tenant, project, actor, actor))
            self.sql('issue_db', "INSERT INTO taska.project_counters(tenant_id,project_id,next_issue_number,lifetime_created) VALUES('%s','%s',4,3);" % (tenant, project))
            for number, issue in enumerate(issues, 1):
                self.sql('issue_db', "INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) VALUES('%s','%s','%s',%s,'LINK-%s','TASK','Owned private target %s','TODO','MEDIUM','%s');" % (tenant, issue, project, number, number, number, actor))
            self.ready(client, '/api/v1/projects/' + project)
            self.ready(client, '/api/v1/issues/' + issues[0] + '/links')
            fixtures.append((tenant, client, project, issues))
        tenant, owner, project, (source, target, warm) = fixtures[0]
        foreign_tenant, foreign, foreign_project, foreign_issues = fixtures[1]
        path = '/api/v1/issues/' + source + '/links'
        target_path = '/api/v1/issues/' + target + '/links'

        # Отдельный проект той же компании: MEMBER не должен узнать его данные через связь.
        hidden_project, hidden_issue = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('project_db', "INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by,admission_state) VALUES('%s','%s','HIDE','Owned hidden project','%s','OPEN');" % (tenant, hidden_project, actor))
        self.sql('issue_db', "INSERT INTO taska.project_counters(tenant_id,project_id,next_issue_number,lifetime_created) VALUES('%s','%s',2,1);INSERT INTO taska.issues(tenant_id,id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) VALUES('%s','%s','%s',1,'HIDE-1','TASK','Owned inaccessible title','TODO','MEDIUM','%s');" % (tenant, hidden_project, tenant, hidden_issue, hidden_project, actor))
        members = {}
        for role in ('MEMBER', 'VIEWER', 'OUTSIDE'):
            user = str(uuid.uuid4())
            self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','%s@harness.invalid','Owned link participant','ACTIVE','USER');" % (user, user))
            self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, user))
            if role != 'OUTSIDE':
                self.sql('project_db', "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by,root_membership_version) VALUES('%s','%s','%s','%s','%s',1);" % (tenant, project, user, role, actor))
            client, _ = self.member_client(tenant, user, 1)
            client.timeout = 60
            self.ready(client, '/api/v1/tenants/' + tenant + '/capabilities')
            members[role] = (user, client)
        member = members['MEMBER'][1]
        viewer = members['VIEWER'][1]
        outside = members['OUTSIDE'][1]
        self.ready(member, path)
        self.ready(viewer, path)

        # Отсутствие project membership скрывает проект (404); VIEWER видит его, но не пишет (403).
        before = self.link_state(tenant)
        for client, endpoint, expected in ((member, foreign_issues[0], 404), (member, hidden_issue, 404),
                                           (viewer, target, 403), (outside, target, 404)):
            response = client.expect('POST', path, expected, {'targetIssueId': endpoint, 'linkType': 'BLOCKS'})
            e.require(b'Owned inaccessible title' not in response.body, 'Refusal disclosed target title')
            e.require(self.link_state(tenant) == before, 'Denied create changed state')
        foreign.expect('GET', path, 404)
        member.expect('POST', path, 400, {'targetIssueId': source, 'linkType': 'BLOCKS'})
        e.require(self.link_state(tenant) == before, 'Self-link changed state')

        link = member.expect('POST', path, 201, {'targetIssueId': target, 'linkType': 'BLOCKS'}).json()
        left = viewer.expect('GET', path, 200).json()['items'][0]
        right = viewer.expect('GET', target_path, 200).json()['items'][0]
        e.require(left['viewLinkType'] == 'ISSUE_LINK_VIEW_TYPE_BLOCKS' and right['viewLinkType'] == 'ISSUE_LINK_VIEW_TYPE_IS_BLOCKED_BY', 'Link direction mismatch')
        e.require(left['target']['id'] == target and right['target']['id'] == source, 'Link preview points to wrong endpoint')
        panel = owner.expect('GET', '/api/v1/issues/' + source, 200).json()
        e.require(panel['issue']['links'][0]['id'] == link['id'], 'Panel lost native links')
        e.require(panel['issue']['version'] == 2, 'Source version not advanced')
        before = self.link_state(tenant)
        duplicate = member.expect('POST', path, 409, {'targetIssueId': target, 'linkType': 'BLOCKS'}).json()
        e.require(duplicate['details']['code'] == 'ISSUE_LINK_EXISTS', 'Duplicate link lost its code')
        viewer.expect('DELETE', path + '/' + link['id'], 403)
        member.expect('DELETE', '/api/v1/issues/' + warm + '/links/' + link['id'], 404)
        foreign.expect('DELETE', path + '/' + link['id'], 404)
        e.require(self.link_state(tenant) == before, 'Duplicate or denied delete changed state')
        member.expect('POST', target_path, 201, {'targetIssueId': source, 'linkType': 'BLOCKS'})

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda reverse: member.request('POST', target_path if reverse else path,
                {'targetIssueId': source if reverse else target, 'linkType': 'RELATES_TO'}), (False, True)))
        e.require(sorted(r.status for r in outcomes) == [201, 409], 'Concurrent related duplicate was not serialized')
        related = next(r.json()['id'] for r in outcomes if r.status == 201)
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda reverse: member.request('DELETE', (target_path if reverse else path) + '/' + related), (False, True)))
        e.require(sorted(r.status for r in outcomes) == [204, 404], 'Concurrent delete applied more than once')
        e.require(int(self.sql('issue_db', "SELECT count(*) FROM taska.issue_history WHERE tenant_id='%s';" % tenant).strip()) == 8, 'Concurrent mutations duplicated history')
        e.require(int(self.sql('issue_db', "SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s';" % tenant).strip()) == 8, 'Concurrent mutations duplicated outbox')

        self.sql('issue_db', "UPDATE taska.issues SET deleted_at=now() WHERE tenant_id='%s' AND id='%s';" % (tenant, target))
        e.require(owner.expect('GET', path, 200).json()['items'] == [], 'Deleted target remained visible in list')
        panel = owner.expect('GET', '/api/v1/issues/' + source, 200).json()
        e.require(panel['issue']['links'] == [] and not any(h['eventType'] in ('LINK_CREATED', 'LINK_DELETED') for h in panel['history']), 'Deleted target remained visible in panel/history')
        before = self.link_state(tenant)
        owner.expect('POST', path, 404, {'targetIssueId': target, 'linkType': 'DUPLICATES'})
        e.require(self.link_state(tenant) == before, 'Deleted target create changed state')
        member.expect('DELETE', path + '/' + link['id'], 204)

        self.sql('project_db', "UPDATE taska.projects SET archived_at=now() WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        before = self.link_state(tenant)
        owner.expect('POST', path, 403, {'targetIssueId': warm, 'linkType': 'RELATES_TO'})
        e.require(self.link_state(tenant) == before, 'Archived project mutation changed state')
        self.sql('project_db', "UPDATE taska.projects SET archived_at=NULL WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        pause = str(uuid.uuid4())
        self.sql('tenant_db', "INSERT INTO taska.tenant_restrictions(tenant_id,kind,source_id,active,version,reason_code,created_by,created_at) VALUES('%s','OWNER_PAUSE','%s',true,1,'OWNER_PAUSE','%s',now());UPDATE taska.tenants SET restriction_version=restriction_version+1,version=version+1 WHERE id='%s';" % (tenant, pause, actor, tenant))
        owner.expect('POST', path, 403, {'targetIssueId': warm, 'linkType': 'RELATES_TO'})
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % actor)
        owner.expect('POST', path, 403, {'targetIssueId': warm, 'linkType': 'RELATES_TO'})
        self.sql('auth_db', "UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE user_id='%s';" % actor)
        admin = owner.expect('POST', path, 201, {'targetIssueId': warm, 'linkType': 'RELATES_TO'}).json()
        e.require(int(self.sql('issue_db', "SELECT count(*) FROM taska.issue_authorization_audit WHERE tenant_id='%s' AND actor_id='%s' AND action='createIssueLink';" % (tenant, actor)).strip()) > 0, 'Administrative link bypass missing audit')
        owner.expect('DELETE', path + '/' + admin['id'], 204)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';UPDATE taska.web_sessions SET assurance='PASSWORD' WHERE user_id='%s';" % (actor, actor))
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='SUSPENDED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (tenant, members['VIEWER'][0]))
        e.require(viewer.request('GET', path).status in (401, 403), 'Suspended membership retained link access')
        e.require(self.sql('issue_db', "SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s' AND (payload::text LIKE '%%Owned private%%' OR payload::text LIKE '%%Owned link participant%%');" % tenant).strip() == '0', 'Outbox disclosed title or author profile')
        return {'bothEndpointIsolation': 'PASS', 'currentRolePolicy': 'PASS', 'directionsAndConcurrentMutations': 'PASS',
                'deletedTargetViewsAndCleanup': 'PASS', 'archivedAndRevokedRefusal': 'PASS', 'auditedAdministrativeAuthority': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='issue-links', local_cls=IssueLinksLocal)
