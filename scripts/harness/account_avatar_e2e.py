"""TAS-366: classic и native с общим Root и собственным версионируемым S3."""
import base64
from concurrent.futures import ThreadPoolExecutor
import copy
import json
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from account_profile_e2e import AccountProfileLocal, profile_store


class AvatarStorage:
    profile = '/api/v1/users/me'
    avatar = profile + '/avatar'
    bucket = 'e2e-avatars'
    png = base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a0uUAAAAASUVORK5CYII=')

    def admin_routes(self):
        for method, action in (('CreateAdminAvatarUploadUrl', 'createAdminAvatarUploadUrl'),
                               ('ConfirmAdminAvatarUpload', 'confirmAdminAvatarUpload')):
            self.edge('api-gateway', 'auth-service', 'ru.taska.profile.v1.ProfileService/' + method,
                      action, ['WEB_GLOBAL'], ['account:write'], mode='NONE')

    def prepare_avatar_storage(self, extra_services=None):
        compose = json.loads(self.compose_file.read_text())
        compose['services']['storage']['ports'] = ['127.0.0.1::9000']
        e.private_json(self.compose_file, compose)
        self.compose('up', '-d', '--no-deps', 'storage', timeout=180)
        self.storage = 'http://' + self.compose('port', 'storage', '9000').strip()
        env = compose['services']['auth-service']['environment']
        env['STORAGE_PUBLIC_URL'] = self.storage
        env['STORAGE_BUCKET_AVATARS'] = self.bucket
        if extra_services:
            extra_services(compose)
        e.private_json(self.compose_file, compose)
        auth_props = self.material / 'auth-service/application.properties'
        auth_props.write_text(auth_props.read_text() + 'storage.public-url=' + self.storage
                              + '\nstorage.bucket=' + self.bucket + '\ntaska.avatar.cleanup-delay=PT1S\n')
        # Используем тот же SDK, который упакован в auth-service.
        libraries = self.material / 'avatar-s3-libs'
        libraries.mkdir(mode=0o700)
        with zipfile.ZipFile(self.dir / 'jars/auth-service.jar') as archive:
            for entry in archive.namelist():
                if entry.startswith('BOOT-INF/lib/') and entry.endswith('.jar'):
                    (libraries / entry.rsplit('/', 1)[1]).write_bytes(archive.read(entry))
        params = self.material / 'avatar-s3.json'
        e.private_json(params, {'endpoint': self.storage, 'bucket': self.bucket,
                                'access': env['STORAGE_ACCESS_KEY'], 'secret': env['STORAGE_SECRET_KEY']})
        e.run_command(['java', '--class-path', str(libraries / '*'),
                       str(self.root / 'scripts/harness/AttachmentS3Fixture.java'), str(params)], self.root, 90,
                      diagnostic_path=self.dir / 'avatar-storage-diagnostic.json')

    def set_upload_flag(self, actor, value, version):
        self.sql('tenant_db', """
            INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)
            SELECT key,%d,value_type,'%s'::jsonb,now(),'%s',now()
            FROM taska.platform_configuration_definitions WHERE key='AVATAR_UPLOAD'
            """ % (version, str(value).lower(), actor))

    def s3(self, method, url, status, content=None):
        parsed = urllib.parse.urlsplit(url)
        expected = urllib.parse.urlsplit(self.storage)
        e.require((parsed.scheme, parsed.netloc) == (expected.scheme, expected.netloc),
                  'Ссылка не использует опубликованный адрес собственного S3')
        e.require(parsed.path.startswith('/' + self.bucket + '/'), 'Ссылка не использует bucket этого RUN')
        headers = {'Content-Type': 'image/png'} if content is not None else {}
        request = urllib.request.Request(url, data=content, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=15) as result:
                e.require(result.status in status, 'Неожиданный статус операции S3')
                return result.read(2_000_001)
        except urllib.error.HTTPError as error:
            e.require(error.code in status, 'Операция S3 вернула HTTP %s' % error.code)
            return None
        except (urllib.error.URLError, TimeoutError):
            raise e.Failure('Недоступен собственный endpoint S3') from None


class AccountAvatarLocal(AvatarStorage, AccountProfileLocal):
    classic_identity = 'classic-avatar-reader'
    identities = AccountProfileLocal.identities + (classic_identity,)

    def applications(self):
        return self.modules + ('classic-auth', 'classic-gateway')

    def start_applications(self):
        self.compose('up', '-d', *self.modules, timeout=180)
        auth = 'http://' + self.compose('port', 'auth-service', '8080').strip()
        self.wait_ready(auth)
        self.compose('up', '-d', '--no-deps', 'classic-auth', 'classic-gateway', timeout=180)

    def add_classic(self, compose):
        services = compose['services']
        jwt_secret = base64.b64encode(secrets.token_bytes(48)).decode()
        for classic, module in (('classic-auth', 'auth-service'), ('classic-gateway', 'api-gateway')):
            service = copy.deepcopy(services[module])
            service['environment'].update(JWT_SECRET=jwt_secret, AUTH_GRPC_HOST='classic-auth')
            service['ports'] = ['127.0.0.1::8080']
            identity = self.material / classic
            identity.mkdir(mode=0o700)
            service['volumes'][1] = str(identity) + ':/run/identity:ro'
            props = 'taska.rpc.context.enabled=false\n'
            if classic == 'classic-auth':
                # Схему общей БД auth мигрирует экземпляр auth-service из native-контура.
                props += 'spring.liquibase.enabled=false\n'
                service['volumes'].append(str(self.material / self.classic_identity) + ':/run/classic-root:ro')
                props += '\n'.join('taska.avatar.classic-root.' + key + '=' + value for key, value in {
                    'enabled': 'true', 'port': '9090', 'authority-host': 'auth-service', 'authority-port': '9090',
                    'trust-snapshot': '/run/trust/trust.json',
                    'ca-certificate': '/run/classic-root/ca.crt', 'certificate': '/run/classic-root/tls.crt',
                    'private-key': '/run/classic-root/tls.key', 'signing-key': '/run/classic-root/active.signing.json',
                }.items()) + '\n'
            (identity / 'application.properties').write_text(props)
            services[classic] = service

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for method, action in (('CreateAvatarUploadUrl', 'createAvatarUploadUrl'),
                               ('ConfirmAvatarUpload', 'confirmAvatarUpload'),
                               ('DeleteMyAvatar', 'deleteMyAvatar')):
            rpc = 'ru.taska.profile.v1.ProfileService/' + method
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_TENANT', 'USER_PAT'], ['read', 'write'])
            self.edge('api-gateway', 'auth-service', rpc, action, ['WEB_GLOBAL'],
                      ['account:read', 'account:write'], mode='NONE')
        self.admin_routes()
        self.edge(self.classic_identity, 'tenant-service',
                  'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        self.refresh()
        self.prepare_avatar_storage(self.add_classic)

    def upload_with_ticket(self, client, content):
        ticket = client.expect('POST', self.avatar + '/upload-url', 200,
                               {'fileName': 'owned.png', 'contentType': 'image/png',
                                'sizeBytes': len(content)}).json()
        e.require(0 < ticket['expiresIn'] <= 300, 'Недопустимый срок PUT')
        self.s3('PUT', ticket['uploadUrl'], (200,), content)
        body = {'objectKey': ticket['objectKey'], 'fileName': 'owned.png', 'contentType': 'image/png'}
        return body, ticket['uploadUrl']

    def upload(self, client, content):
        return self.upload_with_ticket(client, content)[0]

    def wait_upload_policy(self, client):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            response = client.request('GET', self.profile)
            if response.status == 200:
                capability = response.json().get('avatarUpload')
                if capability and not capability['unavailable']:
                    return capability
            time.sleep(0.5)
        raise e.Blocked('Источник политики аватара не стал доступен')

    def classic_scenarios(self, native_client):
        endpoint = 'http://' + self.compose('port', 'classic-gateway', '8080').strip()
        actor = uuid.uuid4()
        password = secrets.token_hex(20)
        email = 'classic-avatar@harness.invalid'
        self.sql('auth_db', """
            INSERT INTO taska.users(id,email,display_name,status,global_role)
            VALUES('%s','%s','Classic avatar','ACTIVE','USER');
            INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo)
            VALUES('%s','PASSWORD',crypt('%s',gen_salt('bf')),'BCRYPT');
            """ % (actor, email, actor, password))
        token = e.Http(endpoint).expect('POST', '/api/v1/auth/login', 200,
                                       {'email': email, 'password': password}).json()['accessToken']
        client = e.Http(endpoint, token)
        e.require(self.wait_upload_policy(client)['allowed'], 'Classic не получил разрешение из Root')
        first = self.upload(client, self.png)
        published = client.expect('POST', self.avatar + '/confirm', 200, first).json()
        e.require(self.s3('GET', published['downloadUrl'], (200,)) == self.png, 'Classic не читает аватар из S3')
        pending = self.upload(client, self.png)
        intent = uuid.UUID(pending['objectKey'].split('/')[-2])
        state_query = "SELECT expires_at FROM taska.avatar_object_manifest WHERE id='%s'" % intent
        expires = self.sql('auth_db', state_query)
        profile_before = self.profile_state(actor)
        request = {'fileName': 'owned.png', 'contentType': 'image/png', 'sizeBytes': len(self.png)}

        self.set_upload_flag(actor, False, 4)
        for client_to_check in (client, native_client):
            upload = client_to_check.expect('POST', self.avatar + '/upload-url', 403, request).json()
            e.require(upload['details']['disabledFlags'] == 'AVATAR_UPLOAD', 'Off не запретил выдачу URL')
        for payload in (first, pending):
            denied = client.expect('POST', self.avatar + '/confirm', 403, payload).json()
            e.require(denied['details']['code'] == 'CAPABILITY_DISABLED', 'Off не запретил confirm')
        current = client.expect('GET', self.profile, 200).json()
        e.require(current['avatar']['id'] == published['id'] and not current['avatarUpload']['allowed'],
                  'Off изменил опубликованный аватар')
        e.require(self.sql('auth_db', state_query) == expires and self.profile_state(actor) == profile_before,
                  'Off изменил профиль или срок intent')

        self.set_upload_flag(actor, True, 5)
        self.compose('stop', 'tenant-service', timeout=60)
        try:
            current = client.expect('GET', self.profile, 200).json()
            e.require(current['avatarUpload']['unavailable'] and current['avatar']['id'] == published['id'],
                      'Потеря Root скрыла аватар или оставила флаг доступным')
            e.require(self.s3('GET', current['avatar']['downloadUrl'], (200,)) == self.png,
                      'Ссылка из профиля недоступна без Root')
            for path, body in (('/upload-url', request), ('/confirm', pending)):
                unavailable = client.expect('POST', self.avatar + path, 503, body).json()
                e.require(unavailable['details']['code'] == 'DEPENDENCY_UNAVAILABLE', 'Ожидался отказ Root')
            e.require(self.sql('auth_db', state_query) == expires and self.profile_state(actor) == profile_before,
                      'Отказ Root изменил профиль или срок intent')
        finally:
            self.compose('start', 'tenant-service', timeout=60)

        e.require(self.wait_upload_policy(client)['allowed'], 'Classic не восстановил доступ к Root')
        confirmed = client.expect('POST', self.avatar + '/confirm', 200, pending).json()
        e.require(confirmed['id'] != published['id'] and self.s3('GET', confirmed['downloadUrl'], (200,)) == self.png,
                  'Действующий intent не подтвердился после восстановления Root')
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s'" % actor)
        client.expect('POST', '/api/v1/admin/users/' + str(actor) + '/avatar/upload-url', 503, request)
        e.require(client.expect('GET', self.profile, 200).json()['avatar']['id'] == confirmed['id'],
                  'Legacy роль дала доступ к административной записи')
        self.sql('auth_db', """
            UPDATE taska.users SET status='LOCKED',locked_until=now()+interval '10 minutes' WHERE id='%s'
            """ % actor)
        client.expect('DELETE', self.avatar, 204)
        client.expect('DELETE', self.avatar, 204)
        e.require(client.expect('GET', self.profile, 200).json()['avatar'] is None, 'Classic не удалил аватар')
        return {'classicUploadAndRead': 'PASS', 'sharedLiveFlag': 'PASS', 'classicRootOutageAndRecovery': 'PASS',
                'legacyAdminDeniedAndLockedSelfDelete': 'PASS'}

    def admin_scenarios(self, target, target_client, pat):
        admin, another_target = str(uuid.uuid4()), str(uuid.uuid4())
        self.sql('auth_db', """
            INSERT INTO taska.users(id,email,display_name,status,global_role) VALUES
            ('%s','avatar-admin@harness.invalid','Avatar admin','ACTIVE','GLOBAL_ADMIN'),
            ('%s','avatar-other@harness.invalid','Another account','ACTIVE','USER')
            """ % (admin, another_target))
        admin_path = '/api/v1/admin/users/' + target + '/avatar'
        other_path = '/api/v1/admin/users/' + another_target + '/avatar'
        operator = self.global_client(admin)
        request = {'fileName': 'owned.png', 'contentType': 'image/png', 'sizeBytes': len(self.png)}
        previous = self.upload(target_client, self.png)
        before = target_client.expect('POST', self.avatar + '/confirm', 200, previous).json()['id']

        self.set_upload_flag(target, False, 6)
        target_client.expect('POST', self.avatar + '/upload-url', 403, request)
        role_denied = target_client.expect('POST', admin_path + '/upload-url', 403, request).json()
        e.require(role_denied['code'] == 'PERMISSION_DENIED',
                  'Обычная веб-сессия не получила отказ по правам администратора')
        pat_denied = pat.expect('POST', admin_path + '/upload-url', 403, request).json()
        e.require(pat_denied['details']['reason'] == 'SESSION_REQUIRED', 'Административная загрузка разрешила PAT')
        mfa_denied = operator.expect('POST', admin_path + '/upload-url', 403, request).json()
        e.require(mfa_denied['details'].get('code') == 'MFA_REQUIRED',
                  'Веб-сессия администратора без второго фактора должна требовать MFA')
        e.require(self.sql('auth_db', 'SELECT count(*) FROM taska.avatar_object_manifest '
                           'WHERE admin_actor_id IS NOT NULL').strip() == '0',
                  'После отказа создана административная загрузка')
        another_session = self.global_client(admin)
        self.sql('auth_db', "UPDATE taska.web_sessions SET assurance='ADMIN_EMAIL_MFA' WHERE user_id='%s'" % admin)
        ticket = operator.expect('POST', admin_path + '/upload-url', 200, request)
        e.require('no-store' in (ticket.header('Cache-Control') or ''), 'PUT-ссылка может кешироваться')
        ticket = ticket.json()
        self.s3('PUT', ticket['uploadUrl'], (200,), self.png)
        pending = {'objectKey': ticket['objectKey'], 'fileName': 'owned.png', 'contentType': 'image/png'}
        intent = uuid.UUID(pending['objectKey'].split('/')[-2])
        operator.expect('POST', other_path + '/confirm', 404, pending)
        another_session.expect('POST', admin_path + '/confirm', 404, pending)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s'" % admin)
        operator.expect('POST', admin_path + '/confirm', 403, pending)
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s'" % admin)

        audit = "SELECT count(*) FROM taska.avatar_admin_audit WHERE intent_id='%s'" % intent
        self.sql('auth_db', 'ALTER TABLE taska.avatar_admin_audit ADD CONSTRAINT fixture_audit_fault CHECK (false)')
        try:
            operator.expect('POST', admin_path + '/confirm', 500, pending)
            actual = target_client.expect('GET', self.profile, 200).json()['avatar']['id']
            e.require(actual == before and self.sql('auth_db', audit).strip() == '0',
                      'Отказ аудита изменил опубликованный аватар')
        finally:
            self.sql('auth_db', 'ALTER TABLE taska.avatar_admin_audit DROP CONSTRAINT fixture_audit_fault')
        request_id = str(uuid.uuid4())
        operator.expect('POST', admin_path + '/confirm', 204, pending, {'X-Request-Id': request_id})
        operator.expect('POST', admin_path + '/confirm', 204, pending)
        published = target_client.expect('GET', self.profile, 200).json()['avatar']
        e.require(published['id'] == str(intent) and self.s3('GET', published['downloadUrl'], (200,)) == self.png,
                  'Административная замена не опубликовала файл целевого аккаунта')
        actual = self.sql('auth_db', """SELECT jsonb_build_array(actor_id,target_account_id,request_id)
                                      FROM taska.avatar_admin_audit WHERE intent_id='%s'""" % intent).strip()
        e.require(json.loads(actual) == [admin, target, request_id], 'Аудит потерял оператора, цель или запрос')
        e.require(self.sql('auth_db', audit).strip() == '1', 'Повтор подтверждения продублировал аудит')
        self.set_upload_flag(target, True, 7)
        target_client.expect('POST', self.avatar + '/confirm', 404, pending)
        return {'adminAvatarFlagOff': 'PASS', 'adminAvatarCredentialAndIntentBoundary': 'PASS',
                'adminAvatarAuditAtomicity': 'PASS'}

    def scenarios(self):
        actor, clients = self.seed()
        tenant, owner = clients[0]
        _, other = clients[1]
        global_web = self.global_client(actor)
        for company, client in clients:
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001'
                """ % company)
            self.ready_profile(client)
        quota = self.sql('tenant_db', 'SELECT count(*) FROM taska.quota_reservations')
        self.ready_profile(global_web)
        capability = self.wait_upload_policy(owner)
        e.require(capability['allowed'] and capability['maxSizeBytes'] == 2_000_000, 'Политика аватара не опубликована')
        payload = self.upload(owner, self.png)
        first = owner.expect('POST', self.avatar + '/confirm', 200, payload).json()
        e.require(self.s3('GET', first['downloadUrl'], (200,)) == self.png, 'Ссылка не читает опубликованный файл')
        for client in (other, global_web):
            e.require(client.expect('GET', self.profile, 200).json()['avatar']['id'] == first['id'],
                      'В разных контекстах опубликованы разные аватары')
        limit = owner.expect('POST', self.avatar + '/upload-url', 400,
                             {'fileName': 'too-large.png', 'contentType': 'image/png', 'sizeBytes': 2_000_001}).json()
        e.require(limit['details']['maxSizeBytes'] == '2000000', 'Ответ не содержит лимит аватара')
        invalid = self.upload(owner, b'not an image')
        owner.expect('POST', self.avatar + '/confirm', 400, invalid)
        e.require(owner.expect('GET', self.profile, 200).json()['avatar']['id'] == first['id'],
                  'Невалидный файл заменил текущий аватар')
        pending, put_url = self.upload_with_ticket(other, self.png)
        self.set_upload_flag(actor, False, 2)
        for request in (payload, pending):
            refusal = owner.expect('POST', self.avatar + '/confirm', 403, request).json()
            e.require(refusal['details']['code'] == 'CAPABILITY_DISABLED'
                      and refusal['details']['disabledFlags'] == 'AVATAR_UPLOAD', 'Confirm не вернул причину AVATAR_UPLOAD')
        profile = owner.expect('GET', self.profile, 200).json()
        e.require(profile['avatar']['id'] == first['id'] and not profile['avatarUpload']['allowed']
                  and profile['avatarUpload']['disabledFlags'] == ['AVATAR_UPLOAD'], 'Off изменил профиль')
        self.set_upload_flag(actor, True, 3)
        expired_id = uuid.UUID(invalid['objectKey'].split('/')[-2])
        self.sql('auth_db', """
            UPDATE taska.avatar_object_manifest
            SET put_until=now()-interval '10 minutes',expires_at=now()-interval '2 minutes'
            WHERE id='%s'
            """ % expired_id)
        owner.expect('POST', self.avatar + '/confirm', 404, invalid)
        # Отказ в собственной БД после S3 copy. Повтор продолжает уже сохранённое намерение.
        pending_id = uuid.UUID(pending['objectKey'].split('/')[-2])
        self.sql('auth_db', "ALTER TABLE taska.user_avatars ADD CONSTRAINT fixture_avatar_fault CHECK (id <> '%s')" % pending_id)
        try:
            other.expect('POST', self.avatar + '/confirm', 500, pending)
            e.require(self.sql('auth_db', "SELECT staging_version IS NOT NULL FROM taska.avatar_object_manifest WHERE id='%s'"
                               % pending_id).strip() == 't', 'Версия не пережила отказ транзакции')
            e.require(owner.expect('GET', self.profile, 200).json()['avatar']['id'] == first['id'],
                      'Отказ транзакции потерял предыдущий аватар')
        finally:
            self.sql('auth_db', 'ALTER TABLE taska.user_avatars DROP CONSTRAINT fixture_avatar_fault')
        # Повторный PUT в пределах срока ссылки не должен заменить уже проверенную версию.
        self.s3('PUT', put_url, (200,), bytes(len(self.png)))
        self.compose('restart', 'auth-service', timeout=90)
        self.wait_ready('http://' + self.compose('port', 'auth-service', '8080').strip())
        self.ready_profile(owner)
        self.wait_upload_policy(owner)

        def recover(client):
            return client.expect('POST', self.avatar + '/confirm', 200, pending).json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            second, concurrent = pool.map(recover, (owner, other))
        e.require(second['id'] == concurrent['id'] == str(pending_id) and second['id'] != first['id'],
                  'Конкурентное подтверждение изменило результат операции')
        e.require(self.s3('GET', second['downloadUrl'], (200,)) == self.png,
                  'После перезапуска опубликована другая версия файла')
        repeated = owner.expect('POST', self.avatar + '/confirm', 200, pending).json()
        e.require(repeated['id'] == second['id'], 'Повтор подтвердил другой объект')
        self.flag(actor, 'FREE_PERSONAL_API_TOKENS', True, 2)
        token = owner.expect('POST', '/api/v1/account/tenant-tokens', 201,
                             {'tenantId': tenant, 'name': 'Owned avatar probe', 'scopes': ['write'], 'expiresInDays': 30},
                             {'Idempotency-Key': str(uuid.uuid4())}).json()
        pat = e.Http(self.state['origin'], token['secret'])
        denied = pat.expect('DELETE', self.avatar, 403).json()
        e.require(denied['details']['reason'] == 'SESSION_REQUIRED', 'PAT изменяет аватар')
        foreign = dict(pending, objectKey='global/users/' + str(uuid.uuid4()) + '/avatars/' + str(uuid.uuid4()) + '/staging')
        owner.expect('POST', self.avatar + '/confirm', 404, foreign)
        global_web.expect('DELETE', self.avatar, 204)
        owner.expect('POST', self.avatar + '/confirm', 404, pending)
        e.require(other.expect('GET', self.profile, 200).json()['avatar'] is None, 'Удалённый аватар восстановлен')
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.sql('auth_db', 'SELECT count(*) FROM taska.avatar_object_cleanup').strip() == '0':
                break
            time.sleep(0.5)
        else:
            raise e.Failure('Фоновая очистка не завершилась')
        self.s3('GET', second['downloadUrl'], (404,))
        e.require(quota == self.sql('tenant_db', 'SELECT count(*) FROM taska.quota_reservations'),
                  'Аватар использовал tenant reservation')
        return {'browserUpload': 'PASS', 'crossTenantProfile': 'PASS', 'flagOffAndReplay': 'PASS',
                'validationAndCopyRecovery': 'PASS', 'latePutAndConcurrentRestartRecovery': 'PASS',
                'sessionAndIntentBoundary': 'PASS', 'deleteAndCleanup': 'PASS', 'noTenantQuota': 'PASS',
                **self.classic_scenarios(global_web), **self.admin_scenarios(actor, global_web, pat)}


if __name__ == '__main__':
    t.main(local_cls=AccountAvatarLocal, scenario='account-avatar', store_factory=profile_store)
