"""TAS-551, TAS-584. Отказ записи комментариев и проектов в собственном classic-стеке."""
import argparse
import hashlib
import json
from pathlib import Path
import secrets
import tempfile
import uuid

import e2e as e


def store_for(root):
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    return e.StateStore(root, artifact_directory=Path(tempfile.gettempdir()).resolve()
                        / ('taska-classic-comments-' + checkout))


def sql(local, database, statement):
    return local.compose('exec', '-T', 'database', 'psql', '-U', 'taska', '-d', database,
                         '-v', 'ON_ERROR_STOP=1', '-qAt', input_text=statement).strip()


def snapshot(local, issue):
    # UUID сгенерирован самим RUN; запросы только к собственной isolated Compose БД.
    return json.loads(sql(local, 'issue_db', "SELECT jsonb_build_object("
        "'issue',(SELECT to_jsonb(i) FROM taska.issues i WHERE id='%s'),"
        "'comments',(SELECT jsonb_agg(to_jsonb(c) ORDER BY id) FROM taska.issue_comments c WHERE issue_id='%s'),"
        "'history',(SELECT jsonb_agg(to_jsonb(h) ORDER BY id) FROM taska.issue_history h WHERE issue_id='%s'),"
        "'watchers',(SELECT jsonb_agg(to_jsonb(w) ORDER BY user_id) FROM taska.issue_watchers w WHERE issue_id='%s'),"
        "'outbox',(SELECT jsonb_agg(to_jsonb(o) ORDER BY id) FROM taska.outbox_events o WHERE aggregate_id='%s'));"
        % (issue, issue, issue, issue, issue)))


def project_snapshot(local):
    tables = ('projects', 'project_members', 'project_settings', 'project_issue_types', 'outbox_events')
    fields = ["'%s',(SELECT jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)) FROM taska.%s r)" % (t, t)
              for t in tables]
    return sql(local, 'project_db', 'SELECT jsonb_build_object(' + ','.join(fields) + ');')


def project_commands(local, client, actors, project):
    viewer = actors['V']['id']
    sql(local, 'project_db',
        "INSERT INTO taska.project_members(project_id,user_id,role,added_by) VALUES('%s','%s','VIEWER','%s');"
        % (project, viewer, actors['A']['id']))
    projects = '/api/v1/projects'
    path = projects + '/' + project
    members = path + '/members'
    before = project_snapshot(local)
    for method, route, body in [
            ('POST', projects, {'projectKey': 'FRESH', 'name': 'Owned project'}),
            ('POST', projects, {'projectKey': 'OWNED', 'name': 'Owned project'}),
            ('POST', projects, {'projectKey': 'FRESH', 'name': 'Owned project'}),
            ('PATCH', path, {'name': 'Must not change'}),
            ('POST', members, {'userId': actors['M']['id'], 'role': 'MEMBER'}),
            ('PATCH', members + '/' + viewer, {'role': 'MEMBER'}),
            ('DELETE', members + '/' + viewer, None)]:
        error = client.expect(method, route, 400, body).json()
        e.require(error.get('code') == 'FAILED_PRECONDITION'
                  and error.get('details', {}).get('code') == 'TENANT_REQUIRED',
                  'Unexpected classic project refusal')
        e.require(project_snapshot(local) == before, 'Refusal changed project or outbox')
    e.Http(local.state['origin'], actors['V']['token']).expect('PATCH', path, 403, {'name': 'Forbidden'})
    original = client.expect('GET', path, 200).json()
    unchanged = client.expect('PATCH', path, 200, {'name': 'Owned comments'}).json()
    e.require(unchanged['name'] == original['name'] == 'Owned comments', 'Classic no-op changed name')
    e.require(project_snapshot(local) == before, 'Classic read, ACL or no-op changed project or outbox')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cleanup', help='Signed state.json собственного прерванного local RUN')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    store = store_for(root)
    if args.cleanup:
        state = store.load(Path(args.cleanup))
        if state['tier'] != 'local' or state['environment'] != 'classic-comment-compatibility':
            raise e.Invalid('Допустим только собственный classic-comment local RUN')
        with e.mutex(store.path(state['runId']).parent / '.run-lock'):
            e.Local(root, store, state).cleanup()
        print(json.dumps({'cleanup': 'PASS'}))
        return
    state = store.create(secrets.token_hex(8), 'local', 'classic-comment-compatibility', '')
    local = e.Local(root, store, state)
    report = {'source': e.source(root), 'scenario': 'classic-comment-compatibility', 'status': 'FAIL'}
    print(json.dumps({'runState': str(store.path(state['runId'])), 'status': 'RUNNING'}), flush=True)
    with e.mutex(local.dir / '.run-lock'):
        try:
            actors = local.provision()
            actor = actors['A']['id']
            client = e.Http(state['origin'], actors['A']['token'])
            project, issue, comment = (str(uuid.uuid4()) for _ in range(3))
            # Собственный classic-проект позволяет проверить занятый ключ, права и вложенные команды.
            sql(local, 'project_db',
                "INSERT INTO taska.projects(id,project_key,name,created_by) VALUES('%s','OWNED','Owned comments','%s');"
                "INSERT INTO taska.project_members(project_id,user_id,role,added_by) VALUES('%s','%s','ADMIN','%s');"
                % (project, actor, project, actor, actor))
            project_commands(local, client, actors, project)
            sql(local, 'issue_db',
                "INSERT INTO taska.issues(id,project_id,issue_number,issue_key,issue_type,summary,status_key,priority,reporter_id) "
                "VALUES('%s','%s',1,'OWNED-1','TASK','Owned comments','OPEN','MEDIUM','%s');"
                "INSERT INTO taska.issue_comments(id,issue_id,project_id,author_user_id,body) "
                "VALUES('%s','%s','%s','%s','Preserved fixture');"
                % (issue, project, actor, comment, issue, project, actor))
            path = '/api/v1/projects/' + project + '/issues/' + issue + '/comments'
            before = snapshot(local, issue)
            for method, route, body in [('POST', path, {'body': 'Must not be written'}),
                                        ('PUT', path + '/' + comment, {'body': 'Must not replace fixture'}),
                                        ('DELETE', path + '/' + comment, None)]:
                response = client.expect(method, route, 400, body).json()
                e.require(response.get('code') == 'FAILED_PRECONDITION'
                          and response.get('details', {}).get('code') == 'TENANT_REQUIRED',
                          'Classic comment refusal lost its compatibility reason')
                e.require(snapshot(local, issue) == before, 'Refused classic comment changed state')
            listing = client.expect('GET', path, 200).json()
            e.require(listing['totalCount'] == 1 and len(listing['items']) == 1
                      and listing['items'][0]['id'] == comment
                      and listing['items'][0]['body'] == 'Preserved fixture',
                      'Classic read changed after refused writes')
            e.require(snapshot(local, issue) == before, 'Classic read changed persisted state')
            report.update(status='PASS', createUpdateDeleteRefusal='PASS', statePreservation='PASS',
                          projectWritesRefused='PASS', projectAclAndNoop='PASS', projectStatePreserved='PASS',
                          classicRead='PASS', jars=state['jarRevisions'])
        except Exception as error:
            report['error'] = type(error).__name__
            raise
        finally:
            try:
                local.cleanup()
                report['cleanup'] = state['cleanupStatus']
            finally:
                e.private_json(local.dir / 'classic-comment-report.json', report)
                print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
