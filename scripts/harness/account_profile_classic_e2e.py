"""TAS-477: web-only изменение общего профиля в стандартном classic контуре."""
import json
from pathlib import Path
import secrets
import argparse
import shutil

import e2e as e
from account_profile_e2e import profile_store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cleanup', help='Signed state.json собственного прерванного RUN')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    store = profile_store(root)
    if args.cleanup:
        state = store.load(Path(args.cleanup))
        if state['tier'] != 'local':
            raise e.Invalid('Допустим только собственный local RUN')
        with e.mutex(store.path(state['runId']).parent / '.run-lock'):
            local = e.Local(root, store, state)
            local.cleanup()
            shutil.rmtree(local.dir / 'material', ignore_errors=True)
        print(json.dumps({'cleanup': 'PASS'}))
        return
    state = store.create(secrets.token_hex(8), 'local', 'account-profile-classic', '')
    local = e.Local(root, store, state)
    report = {'source': e.source(root), 'scenario': 'account-profile-classic', 'status': 'FAIL'}
    print(json.dumps({'runState': str(store.path(state['runId'])), 'status': 'RUNNING'}), flush=True)
    with e.mutex(local.dir / '.run-lock'):
        try:
            actors = local.provision()
            owner = e.Http(state['origin'], actors['A']['token'])
            boundary = '\U0001f603' * 128
            profile = owner.expect('PATCH', '/api/v1/users/me', 200, {'displayName': ' ' + boundary + ' '}).json()
            e.require(profile['displayName'] == boundary, 'Classic PATCH потерял Unicode имя')
            e.require(owner.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == boundary, 'Classic read вернул старое имя')
            owner.expect('PATCH', '/api/v1/users/me', 400, {'displayName': boundary + 'x'})
            token = owner.expect('POST', '/api/v1/users/me/access-tokens', 201,
                                 {'name': 'Owned profile read', 'scopes': ['read', 'write'], 'expiresInDays': 30}).json()
            pat = e.Http(state['origin'], token['secret'])
            e.require(pat.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == boundary, 'Classic PAT не читает профиль')
            before = owner.expect('GET', '/api/v1/users/me', 200).json()
            refusal = pat.expect('PATCH', '/api/v1/users/me', 403, {'displayName': 'Forbidden'}).json()
            e.require(refusal.get('details', {}).get('reason') == 'SESSION_REQUIRED', 'Classic PAT обходит web-only')
            e.require(owner.expect('GET', '/api/v1/users/me', 200).json() == before, 'Classic отказ изменил профиль')
            e.require(actors['M']['id'] != profile['id'], 'Фикстуры не независимы')
            foreign = e.Http(state['origin'], actors['M']['token'])
            foreign.expect('PATCH', '/api/v1/users/me', 200, {'displayName': 'Other account'})
            e.require(owner.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == boundary, 'Чужой web actor изменил профиль')
            report.update(status='PASS', classicWebProfile='PASS', classicPatRefusal='PASS',
                          unicodeBoundary='PASS', independentAccounts='PASS', jars=state['jarRevisions'])
        except Exception as error:
            report['error'] = type(error).__name__
            if local.compose_file.exists():
                e.private_json(local.dir / 'profile-diagnostic.json',
                               {'log': local.compose('logs', '--no-color', '--tail', '120', 'auth-service', 'api-gateway')})
            raise
        finally:
            local.cleanup()
            report['cleanup'] = state['cleanupStatus']
            e.private_json(local.dir / 'account-profile-report.json', report)
            print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
