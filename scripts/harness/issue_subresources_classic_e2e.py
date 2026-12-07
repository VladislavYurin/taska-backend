"""TAS-362: comments/worklogs без Idempotency-Key на собственном локальном Compose."""
import json
from pathlib import Path
import secrets
import urllib.parse
import uuid

import e2e as e


def main():
    root = Path(__file__).resolve().parents[2]
    store = e.StateStore(root)
    state = store.create(secrets.token_hex(8), 'local', 'isolated-compose', '')
    local = e.Local(root, store, state)
    report = dict(schemaVersion=1, **e.source(root), status='FAIL', cleanupStatus='PENDING')
    with e.mutex(local.dir / '.run-lock'):
        try:
            actors = local.provision()
            actor = actors['A']['id']
            client = e.Http(state['origin'], actors['A']['token'])
            project = str(uuid.uuid4())
            # Готовые данные собственного classic проекта: его создание через outbox v2
            # требует native контекста и проверяется отдельным project_outbox_e2e.py.
            local.compose('exec', '-T', 'database', 'psql', '-U', 'taska', '-d', 'project_db',
                          '-v', 'ON_ERROR_STOP=1', input_text=(
                              "INSERT INTO taska.projects(id,project_key,name,created_by) VALUES('%s','OWNED','Owned upload','%s');"
                              "INSERT INTO taska.project_members(project_id,user_id,role,added_by) VALUES('%s','%s','ADMIN','%s');"
                              % (project, actor, project, actor, actor)))
            issue = str(uuid.uuid4())
            # Только собственная БД из изолированного Compose; shared stage не используется.
            # В classic tenant_id nullable (0016-trusted-rpc-scope.sql); tenant ACL не включён.
            sql = ("INSERT INTO taska.issues(id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) "
                   "VALUES('%s','%s',1,'OWNED-1','TASK','Owned upload','OPEN','MEDIUM','%s');" % (issue, project, actor))
            local.compose('exec', '-T', 'database', 'psql', '-U', 'taska', '-d', 'issue_db',
                          '-v', 'ON_ERROR_STOP=1', input_text=sql)
            path = '/api/v1/projects/' + project + '/issues/' + issue
            # Старый web-клиент не передаёт Idempotency-Key ни для одной из шести команд.
            comment = client.expect('POST', path + '/comments', 200, {'body': 'Owned classic comment'}).json()
            cp = path + '/comments/' + comment['id']
            updated = client.expect('PUT', cp, 200, {'body': 'Updated classic comment'}).json()
            e.require(updated['body'] == 'Updated classic comment', 'Classic comment update lost content')
            work = client.expect('POST', path + '/worklogs', 201,
                                 {'spentMinutes': 30, 'workDate': '2026-01-01', 'comment': 'Owned work'}).json()
            wp = path + '/worklogs/' + work['id']
            updated = client.expect('PUT', wp, 200, {'spentMinutes': 40}).json()
            e.require(updated['spentMinutes'] == 40, 'Classic worklog update lost time')
            client.expect('DELETE', cp, 204)
            client.expect('DELETE', wp, 204)
            e.require(client.expect('GET', path + '/comments', 200).json()['totalCount'] == 0,
                      'Classic deleted comment is still visible')
            report.update(status='PASS', classicCommentCrud='PASS', classicWorklogCrud='PASS',
                          jarRevisions=state['jarRevisions'])
        finally:
            try:
                local.cleanup()
                report['cleanupStatus'] = state['cleanupStatus']
            finally:
                e.private_json(local.dir / 'classic-subresources-report.json', report)
                print(json.dumps(dict(runId=state['runId'], status=report['status'], cleanupStatus=report['cleanupStatus'])))


if __name__ == '__main__':
    main()
