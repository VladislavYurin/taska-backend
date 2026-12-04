"""TAS-549: контракт classic upload-url на собственном локальном Compose."""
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
            path = '/api/v1/projects/' + project + '/issues/' + issue + '/attachments/upload-url'
            body = dict(fileName='owned.txt', contentType='text/plain', sizeBytes=10)
            key = str(uuid.uuid4())
            first = client.expect('POST', path, 200, body, {'Idempotency-Key': key}).json()
            repeated = client.expect('POST', path, 200, body, {'Idempotency-Key': key}).json()
            for response in (first, repeated):
                # Сверяем срок с реально подписанной S3 capability, не публикуя ссылку.
                signed = urllib.parse.parse_qs(urllib.parse.urlsplit(response['uploadUrl']).query)
                expiry = signed.get('X-Amz-Expires', [])
                e.require(len(expiry) == 1 and expiry[0].isdigit(), 'В подписи S3 отсутствует однозначный срок')
                e.require(response['expiresInSeconds'] == int(expiry[0]) > 0,
                          'Classic REST потерял фактический срок producer')
            e.require(first['objectKey'] != repeated['objectKey'], 'Classic ошибочно применил native idempotency')
            client.expect('POST', path, 400, dict(body, sizeBytes=2097153))
            rows = local.compose('exec', '-T', 'database', 'psql', '-U', 'taska', '-d', 'issue_db', '-At',
                                 '-c', "SELECT count(*) FROM taska.issue_attachments WHERE issue_id='%s';" % issue)
            e.require(rows.strip() == '0', 'Upload-url или отказ создал attachment до confirm')
            report.update(status='PASS', producerExpiry='PASS', classicRepeat='PASS', sizeRefusal='PASS',
                          statePreservation='PASS', jarRevisions=state['jarRevisions'])
        finally:
            try:
                local.cleanup()
                report['cleanupStatus'] = state['cleanupStatus']
            finally:
                e.private_json(local.dir / 'classic-attachment-report.json', report)
                print(json.dumps(dict(runId=state['runId'], status=report['status'], cleanupStatus=report['cleanupStatus'])))


if __name__ == '__main__':
    main()
