"""TAS-344: REST поиска и доски на собственном нативном стеке с A/B-изоляцией."""
import uuid
from urllib.parse import urlencode

import e2e as e
import trusted_rpc_e2e as t
from issue_acl_e2e import IssueAclLocal


class IssueQueriesLocal(IssueAclLocal):
    def scenarios(self):
        actor, clients = self.seed()
        projects = []
        for tenant, client in clients:
            client.timeout = 60
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % tenant)
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph FROM taska.workflow_templates WHERE code='DEFAULT';" % tenant)
            t.wait_protected_read(client, '/api/v1/projects/' + str(uuid.uuid4()), 404)
            project = client.expect('POST', '/api/v1/projects', 201,
                {'projectKey': 'QUE', 'name': 'Owned query fixture'}, {'Idempotency-Key': str(uuid.uuid4())}).json()['id']
            self.ready_workflow(client, project)
            t.wait_protected_read(client, '/api/v1/issues/search?' + urlencode({'projectId': project}), 200)
            projects.append(project)
        issues = []
        for (_, client), project in zip(clients, projects):
            result = []
            for i in range(3):
                result.append(client.expect('POST', '/api/v1/projects/' + project + '/issues', 201,
                    {'issueType': 'TASK', 'summary': 'Query fixture ' + str(i), 'description': 'Owned query fixture', 'priority': 'MEDIUM'},
                    {'Idempotency-Key': str(uuid.uuid4())}).json()['id'])
            issues.append(result)
        tenant, owner = clients[0]
        project = projects[0]
        query = '/api/v1/issues/search?' + urlencode({'query': 'Query fixture', 'pageSize': 2})
        result = owner.expect('GET', query, 200).json()
        e.require(result['totalCount'] == 3 and len(result['items']) == 2, 'Search count/page is not scoped')
        e.require({row['id'] for row in result['items']} <= set(issues[0]), 'Search leaked foreign issue')
        final = owner.expect('GET', query + '&page=1', 200).json()
        e.require(len(final['items']) == 1 and final['totalCount'] == 3, 'Search lost final page')
        e.require({row['id'] for row in result['items'] + final['items']} == set(issues[0]), 'Search pages overlap')
        other = clients[1][1]
        other_first = other.expect('GET', query, 200).json()
        other_last = other.expect('GET', query + '&page=1', 200).json()
        e.require(other_first['totalCount'] == 3 and other_last['totalCount'] == 3,
                  'Company B search lost its own count')
        e.require({row['id'] for row in other_first['items'] + other_last['items']} == set(issues[1])
                  and set(issues[0]).isdisjoint(issues[1]), 'Company B search leaked company A')
        empty = owner.expect('GET', query + '&page=9', 200).json()
        e.require(empty['totalCount'] == 3 and not empty['items'], 'Empty page lost count')
        owner.expect('GET', '/api/v1/issues/search?' + urlencode({'projectId': projects[1]}), 404)
        board = owner.expect('GET', '/api/v1/projects/' + project + '/board?' + urlencode({'issueType': 'TASK', 'pageSizePerColumn': 1, 'query': 'Q'}), 200).json()
        rows = [row for column in board['columns'] for row in column['issues']] + board['unplacedIssues']
        e.require(rows and {row['id'] for row in rows} <= set(issues[0]), 'Board leaked foreign issue')
        column = next(c for c in board['columns'] if c['issues'])
        e.require(column['totalCount'] == 3 and len(column['issues']) == 1 and column['hasMore'], 'Board window lost filtered total')
        column_path = '/api/v1/projects/' + project + '/board/columns/' + column['statusKey'] + '/issues'
        large = owner.expect('GET', column_path + '?' + urlencode({'issueType': 'TASK', 'pageSize': 200, 'query': 'Q'}), 200).json()
        e.require(len(large['issues']) == 3 and not large['hasMore'], 'Published board pageSize=200 is not supported')
        seen = [column['issues'][0]['id']]
        last = column['issues'][0]
        for _ in range(3):
            cursor_page = owner.expect('GET', column_path + '?' + urlencode({'issueType': 'TASK', 'pageSize': 1, 'query': 'Q',
                'afterCreatedAt': last['createdAt'], 'afterId': last['id']}), 200).json()
            e.require(cursor_page['totalCount'] == 3, 'Cursor lost original filtered total')
            if not cursor_page['issues']:
                e.require(not cursor_page['hasMore'], 'Empty cursor page hasMore is true')
                break
            last = cursor_page['issues'][-1]
            seen.extend(row['id'] for row in cursor_page['issues'])
        e.require(len(seen) == 3 and set(seen) == set(issues[0]), 'Board cursor repeated or skipped issues')
        rpc = self.probe(owner, actor, tenant, project, mode='queries', foreignProject=projects[1])
        self.sql('project_db', "UPDATE taska.projects SET archived_at=now() WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        archived = owner.expect('GET', query, 200).json()
        e.require(archived['totalCount'] == 3, 'Global search silently omitted readable archived project')
        self.sql('project_db', "UPDATE taska.projects SET archived_at=NULL WHERE tenant_id='%s' AND id='%s';" % (tenant, project))
        retired = str(uuid.uuid4())
        old_name, old_email = 'Retired private fixture', 'retired-' + retired + '@harness.invalid'
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','%s','%s','ACTIVE','USER'); DELETE FROM taska.users WHERE id='%s';" % (retired, old_email, old_name, retired))
        self.sql('issue_db', "UPDATE taska.issues SET reporter_id='%s' WHERE tenant_id='%s' AND id='%s';" % (retired, tenant, issues[0][1]))
        historical = owner.expect('GET', '/api/v1/issues/' + issues[0][1], 200).json()
        e.require(old_name not in str(historical) and old_email not in str(historical), 'Deleted reporter profile was exposed')
        self.sql('issue_db', "UPDATE taska.issues SET status_key='RETIRED_STATUS' WHERE tenant_id='%s' AND id='%s';" % (tenant, issues[0][0]))
        unplaced = owner.expect('GET', '/api/v1/projects/' + project + '/board?issueType=TASK', 200).json()
        e.require(unplaced['unplacedTotalCount'] == 1 and unplaced['unplacedIssues'][0]['id'] == issues[0][0], 'Obsolete status disappeared from unplaced')
        return {'archivedSearch': 'PASS', 'deletedReporter': 'PASS', 'boardCursor': 'PASS', 'unplaced': 'PASS', 'rpc': rpc, 'checks': ['global-search-scope', 'search-pagination', 'empty-page-total', 'foreign-project-denied', 'board-scope', 'board-window-total']}


if __name__ == '__main__':
    t.main(scenario='issue-queries', local_cls=IssueQueriesLocal)
