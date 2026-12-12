"""TAS-572. Read-only source ancestry and native migration checks for one candidate checkout."""
from pathlib import Path
import json
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / 'docs/agents/tas-572-sources.json'


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()


def require(ok, message):
    if not ok:
        raise ValueError(message)


def changes(text):
    result = {}
    for entry in json.loads(text)['databaseChangeLog']:
        item = entry['changeSet']
        name = (item['id'], item['author'])
        require(name not in result, 'Duplicate change ' + name[0])
        result[name] = item
    return result


def compare_history(path, source, candidate):
    old = changes(source)
    current = changes(candidate)
    require([i for i in current if i in old] == list(old), 'Missing or reordered changes in ' + path)
    for name, value in old.items():
        require(current[name] == value, 'Change rewritten in ' + path + ' ' + name[0])


def verify(document):
    refs = document['pullRequests']
    require(refs and len({r['number'] for r in refs}) == len(refs), 'Missing or duplicate PR')
    histories = set()
    scripts = set()
    base = document['base']
    for sha in [base, *(p['commit'] for p in refs)]:
        require(re.fullmatch('[a-f0-9]{40}', sha), 'Expected a full commit ID')
        subprocess.run(['git', 'merge-base', '--is-ancestor', sha, 'HEAD'], cwd=ROOT, check=True)
        for path in git('diff', '--name-only', base + '...' + sha, '--', '*/src/main/resources/db/*').splitlines():
            if path.endswith('.sql'):
                require(git('rev-parse', sha + ':' + path) == git('hash-object', path), 'Changed SQL ' + path)
                scripts.add(path)
            if path.endswith('-tenant/changelog.json') or path in {
                    'billing-service/src/main/resources/db/changelog/db.changelog-master.yaml',
                    'tenant-service/src/main/resources/db/changelog/db.changelog-master.yaml'}:
                compare_history(path, git('show', sha + ':' + path), (ROOT / path).read_text())
                histories.add(path)
    for path in sorted(histories):
        history = ROOT / path
        used = {Path(c['sqlFile']['path']).name for i in changes(history.read_text()).values()
                for c in i['changes'] if 'sqlFile' in c}
        require(all(p.name in used for p in history.parent.glob('*.sql')), 'Unregistered SQL in ' + path)
    return dict(status='PASS', head=git('rev-parse', 'HEAD'), pullRequests=len(refs),
                histories=len(histories), checkedSqlFiles=len(scripts))


if __name__ == '__main__':
    print(json.dumps(verify(json.loads(SOURCES.read_text()))))
