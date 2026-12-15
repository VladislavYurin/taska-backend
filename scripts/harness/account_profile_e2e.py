"""TAS-477: единый профиль через реальные native primaries и собственные фикстуры."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import hashlib
from pathlib import Path
import tempfile
import time
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from tenant_tokens_e2e import TenantTokensLocal


class AccountProfileLocal(TenantTokensLocal):
    modules = ('auth-service', 'api-gateway', 'tenant-service', 'billing-service')

    def compose(self, *args, timeout=600, input_text=None):
        return e.run_command(['docker', 'compose', '--env-file', '/dev/null', '-p', self.project,
                              '-f', str(self.compose_file), *args], self.root, timeout, input_text,
                             diagnostic_path=self.dir / 'profile-command-diagnostic.json')

    def configure_container(self, name, service):
        super().configure_container(name, service)
        if name == 'auth-service':
            service.setdefault('ports', []).append('127.0.0.1::9090')

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest', ['WEB_GLOBAL'],
                  ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        for method, action in (('GetUserProfile', 'getUserProfile'), ('UpdateMyProfile', 'updateMyProfile'),
                               ('GetAvatarDownloadUrl', 'getAvatarDownloadUrl'), ('GetUserDetailsByIds', 'getUserDetailsByIds')):
            rpc = 'ru.taska.profile.v1.ProfileService/' + method
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_TENANT', 'USER_PAT'], ['read', 'write'])
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_GLOBAL'],
                      ['account:read', 'account:write'], mode='NONE')
        self.edge('api-gateway', 'tenant-service', 'ru.taska.b2b.v1.TenantService/ListTenantMembers',
                  'listTenantMembers', ['WEB_TENANT'], ['read', 'write'])
        self.refresh()

    def global_client(self, actor, generation=1):
        web = str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.web_sessions(id,user_id,state,assurance,auth_version,created_at,expires_at) VALUES('%s','%s','ACTIVE','PASSWORD',%d,now(),now()+interval '1 hour');" % (web, actor, generation))
        claims = {'sub': actor, 'iss': 'taska-auth', 'aud': ['taska-api'], 'iat': int(time.time()),
                  'exp': int(time.time()) + 600, 'sid': web, 'kind': 'WEB_GLOBAL', 'account_generation': str(generation),
                  'scopes': ['tenants:select', 'tenants:create', 'account:read', 'account:write']}
        b64 = lambda value: base64.urlsafe_b64encode(value).rstrip(b'=')
        data = b64(e.canonical({'alg': 'EdDSA', 'kid': 'owned-access', 'typ': 'JWT'})) + b'.' + b64(e.canonical(claims))
        source, signature = self.material / 'profile-input', self.material / 'profile-signature'
        source.write_bytes(data)
        self.command('java', str(self.root / 'scripts/harness/RpcFixtureKey.java'), 'sign',
                     str(self.material / 'auth-service/jwt.pem'), str(source), str(signature))
        return e.Http(self.state['origin'], (data + b'.' + b64(signature.read_bytes())).decode())

    def profile_state(self, actor):
        return self.sql('auth_db', "SELECT jsonb_build_array(display_name,profile_version,auth_version) FROM taska.users WHERE id='%s';" % actor).strip()

    @staticmethod
    def ready_profile(client):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            response = client.request('GET', '/api/v1/users/me')
            if response.status == 200 and response.json().get('avatarUnavailable') is False:
                return
            time.sleep(0.5)
        raise e.Failure('Чтение profile RPC не стало доступным')

    def direct(self, client, foreign):
        libraries = self.material / 'profile-probe-libs'
        if not libraries.exists():
            libraries.mkdir(mode=0o700)
            with zipfile.ZipFile(self.dir / 'jars/auth-service.jar') as archive:
                for item in archive.infolist():
                    if item.filename.startswith('BOOT-INF/lib/') and item.filename.endswith('.jar'):
                        (libraries / Path(item.filename).name).write_bytes(archive.read(item))
        parameters = self.material / 'profile-probe.json'
        e.private_json(parameters, {'material': str(self.material), 'token': client.token, 'foreign': foreign,
                                   'authPort': int(self.compose('port', 'auth-service', '9090').strip().rsplit(':', 1)[1])})
        output = e.run_command(['java', '--class-path', str(libraries / '*'),
                               str(self.root / 'scripts/harness/AccountProfileProbe.java'), str(parameters)],
                              self.root, 90, diagnostic_path=self.dir / 'profile-probe-diagnostic.json')
        e.require('PROFILE_PROBE_PASS' in output, 'Прямой RPC профиля не прошёл')

    def scenarios(self):
        actor, clients = self.seed(tenants=[str(uuid.uuid4())])
        other_tenant, foreign = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('auth_db', "INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES('%s','foreign-profile@harness.invalid','Foreign','ACTIVE','USER');" % foreign)
        self.sql('tenant_db', "BEGIN;INSERT INTO taska.tenants(id,name,owner_id,lifecycle,creation_kind,plan_version_id,creation_actor_id,creation_request_hash,creation_operation_id) VALUES('%s','Owned B','%s','ACTIVE','FREE','%s','%s',decode('00','hex'),'%s');INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status) VALUES('%s','%s','TENANT_ADMIN','ACTIVE'),('%s','%s','MEMBER','ACTIVE');COMMIT;" % (other_tenant, foreign, str(uuid.uuid4()), foreign, str(uuid.uuid4()), other_tenant, foreign, other_tenant, actor))
        other, _ = self.member_client(other_tenant, actor, 1)
        clients.append((other_tenant, other))
        tenant, owner = clients[0]
        other_tenant, other = clients[1]
        for company, client in clients:
            self.sql('billing_db', "INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode) SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p WHERE id='00000000-0000-8000-8000-000000000001';" % company)
            self.ready_profile(client)
        members_before = self.sql('tenant_db', 'SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m;').strip()
        global_web = self.global_client(actor)
        self.ready_profile(global_web)
        boundary = '\U0001f603' * 128
        changed = owner.expect('PATCH', '/api/v1/users/me', 200, {'displayName': '  ' + boundary + '  '}).json()
        e.require(changed['displayName'] == boundary and 'profileVersion' not in changed, 'PATCH потерял имя или добавил публичную версию')
        for client in (owner, other, global_web):
            e.require(client.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == boundary, 'A/B/global читают разные профили')
        member = next(m for m in owner.expect('GET', '/api/v1/tenants/' + tenant + '/members', 200).json()['items'] if m['userId'] == actor)
        e.require(member['displayName'] == boundary, 'Directory не вмещает принятое имя')
        before = self.profile_state(actor)
        owner.expect('PATCH', '/api/v1/users/me', 200, {'displayName': boundary})
        e.require(self.profile_state(actor) == before, 'Повтор изменил внутреннюю версию')
        for invalid in (boundary + 'x', ' ', 'Bad\nName'):
            refusal = owner.expect('PATCH', '/api/v1/users/me', 400, {'displayName': invalid}).json()
            e.require(refusal.get('details', {}).get('reason') == 'DISPLAY_NAME_INVALID', 'Неверное имя потеряло причину')
            e.require(self.profile_state(actor) == before, 'Отказ изменил профиль')
        global_web.expect('PATCH', '/api/v1/users/me', 200, {'displayName': 'Global web'})
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda name: owner.expect('PATCH', '/api/v1/users/me', 200, {'displayName': name}), ('First', 'Second')))
        e.require(len(results) == 2, 'Потерян конкурентный запрос')
        state = json.loads(self.profile_state(actor))
        e.require(state[0] in ('First', 'Second') and state[1:] == [5, 1], 'Конкуренция потеряла version или изменила auth_version')
        self.flag(actor, 'FREE_PERSONAL_API_TOKENS', True, 2)
        token = owner.expect('POST', '/api/v1/account/tenant-tokens', 201,
                             {'tenantId': tenant, 'name': 'Owned profile read', 'scopes': ['write'], 'expiresInDays': 30},
                             {'Idempotency-Key': str(uuid.uuid4())}).json()
        pat = e.Http(self.state['origin'], token['secret'])
        e.require(pat.expect('GET', '/api/v1/users/me', 200).json().get('avatarUnavailable') is False,
                  'PAT profile read скрыт как недоступное обогащение')
        before = self.profile_state(actor)
        refusal = pat.expect('PATCH', '/api/v1/users/me', 403, {'displayName': 'Forbidden'}).json()
        e.require(refusal.get('details', {}).get('reason') == 'SESSION_REQUIRED', 'PAT изменяет глобальный профиль')
        pat.expect('GET', '/api/v1/users/' + foreign + '/avatar', 404)
        self.direct(pat, foreign)
        e.require(self.profile_state(actor) == before, 'PAT/direct отказ изменил профиль')
        self.direct(global_web, foreign)
        e.require(owner.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == 'Direct web', 'Прямой web RPC не обновил единый профиль')
        owner.expect('DELETE', '/api/v1/users/me/access-tokens/' + token['metadata']['id'], 204)
        e.require(pat.request('GET', '/api/v1/users/me').status in (401, 403), 'Отозванный PAT читает профиль')
        # Отзываем обычное B membership; owner и last-admin защита не обходятся.
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='REMOVED',version=version+1 WHERE tenant_id='%s' AND user_id='%s';" % (other_tenant, actor))
        e.require(owner.expect('GET', '/api/v1/users/me', 200).json()['displayName'] == 'Direct web', 'Удаление членства удалило профиль')
        remaining = self.sql('tenant_db', "SELECT jsonb_agg(to_jsonb(m) ORDER BY tenant_id,user_id) FROM taska.tenant_memberships m WHERE user_id='%s' AND tenant_id='%s';" % (actor, tenant)).strip()
        original_a = [m for m in json.loads(members_before) if m['tenant_id'] == tenant]
        e.require(json.loads(remaining) == original_a, 'Изменение профиля переписало membership A')
        return {'globalProfileAcrossCompanies': 'PASS', 'unicodeAndRefusalPreservation': 'PASS',
                'atomicInternalVersionAndStableAuth': 'PASS', 'nativePatReadAndWriteRefusal': 'PASS',
                'directRpcActorBinding': 'PASS', 'foreignAvatarIsolation': 'PASS',
                'revocationAndMembershipIndependence': 'PASS'}


def profile_store(root):
    # Docker Desktop может не экспортировать ignored target; ключ и ownership остаются штатными.
    checkout = hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-account-profile-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(local_cls=AccountProfileLocal, scenario='account-profile', store_factory=profile_store)
