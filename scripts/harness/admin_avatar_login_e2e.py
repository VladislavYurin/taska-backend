"""TAS-554: вход с почтовым кодом и замена аватара в одном локальном контуре."""
import uuid

import e2e as e
import trusted_rpc_e2e as t
from account_avatar_e2e import AvatarStorage
from account_profile_e2e import profile_store
from admin_email_mfa_e2e import AdminEmailMfaLocal


class AdminAvatarLoginLocal(AvatarStorage, AdminEmailMfaLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('auth-service', 'tenant-service',
                  'ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot',
                  'getPlatformConfigurationSnapshot', ['SERVICE'], ['read'], 'admin', 'NONE')
        self.admin_routes()
        self.refresh()
        self.prepare_avatar_storage()

    def scenarios(self):
        public = e.Http(self.state['origin'], timeout=20)
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        admin, credentials = self.user('owned-avatar-operator')
        target, account = self.user('owned-avatar-target', admin=False)
        self.set_upload_flag(admin, False, 2)
        login = public.expect('POST', self.start, 200, account, self.mutation_headers()).json()
        owner = e.Http(self.state['origin'], login['accessToken'])
        profile = owner.expect('GET', self.profile, 200).json()
        e.require(profile['avatar'] is None and profile['avatarUpload']['disabledFlags'] == ['AVATAR_UPLOAD'],
                  'Начальная проверка целевого аккаунта или политики не прошла')
        challenge = public.expect('POST', self.start, 200, credentials, self.mutation_headers()).json()
        e.require('accessToken' not in challenge and self.sessions(admin) == 0,
                  'До подтверждения почты появилась сессия администратора')
        code = self.wait_mail(mailbox, credentials['email'], 1)
        path = self.mfa + str(uuid.UUID(challenge['challengeId'])) + '/verify'
        session = public.expect('POST', path, 200, {'code': code}, self.mutation_headers()).json()
        e.require(session['mfaVerified'] and session['userId'] == admin and self.sessions(admin) == 1,
                  'После ввода кода не получена сессия оператора')
        operator = e.Http(self.state['origin'], session['accessToken'])
        route = '/api/v1/admin/users/' + target + '/avatar'
        request = {'fileName': 'owned.png', 'contentType': 'image/png', 'sizeBytes': len(self.png)}
        ticket = operator.expect('POST', route + '/upload-url', 200, request).json()
        self.s3('PUT', ticket['uploadUrl'], (200,), self.png)
        intent = str(uuid.UUID(ticket['objectKey'].split('/')[-2]))
        payload = {'objectKey': ticket['objectKey'], 'fileName': 'owned.png', 'contentType': 'image/png'}
        for _ in range(2):
            operator.expect('POST', route + '/confirm', 204, payload)
        avatar = owner.expect('GET', self.profile, 200).json()['avatar']
        e.require(avatar['id'] == intent and self.s3('GET', avatar['downloadUrl'], (200,)) == self.png,
                  'Целевой аккаунт не получил опубликованный файл')
        audit = self.sql('auth_db', """
            SELECT count(*) FROM taska.avatar_admin_audit
            WHERE actor_id='%s' AND target_account_id='%s' AND intent_id='%s'
            """ % (admin, target, intent)).strip()
        e.require(audit == '1', 'Аудит не сохранил единственную замену аватара')
        return {'emailMfaLogin': 'PASS', 'avatarWithIssuedSession': 'PASS', 'replayAndAudit': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='admin-avatar-login', local_cls=AdminAvatarLoginLocal,
           store_factory=profile_store)
