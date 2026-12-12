"""TAS-487. Operator-initiated deletion, on owned local accounts only."""
import e2e as e
import trusted_rpc_e2e as t
from account_deletion_e2e import AccountDeletionLocal
from tenant_rename_e2e import TenantRenameLocal


class AdministrativeDeletionLocal(AccountDeletionLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for rpc, action in [('GetGlobalAccount', 'getGlobalAccount'),
                            ('AdminDeleteAccount', 'adminDeleteAccount')]:
            self.edge('api-gateway', 'auth-service',
                      'ru.taska.b2b.v1.AdminUserManagementService/' + rpc,
                      action, ['WEB_GLOBAL'], ['account:write'], mode='NONE')
        self.refresh()

    def scenarios(self):
        owner, tenants = self.seed()
        tenant = tenants[0][0]
        operator = TenantRenameLocal.user(self, 'operator@harness.invalid', 'GLOBAL_ADMIN')
        user, _, victim = self.deletion_user(tenant)
        self.sql('auth_db', "UPDATE taska.users SET email_verified_at=now() WHERE id='%s'" % operator)
        admin = TenantRenameLocal.web_client(self, operator, assurance='ADMIN_EMAIL_MFA',
                                             global_scopes=['account:write'])
        root = '/api/v1/admin/accounts/'
        t.wait_protected_read(admin, root + user, 200)
        current = admin.expect('GET', root + user, 200).json()
        payload = {'confirmed': True, 'reason': 'Owned operator approval', 'expectedAccountVersion': current['version']}
        url = root + user + '/deletion'
        headers = TenantRenameLocal.headers(current['version'])
        victim.expect('POST', url, 403, payload, headers)
        admin.expect('POST', url, 400, dict(payload, expectedAccountVersion='2'), headers)
        admin.expect('POST', url, 412, dict(payload, expectedAccountVersion='2'), TenantRenameLocal.headers('2'))
        blocked = admin.expect('POST', root + owner + '/deletion', 409, payload, TenantRenameLocal.headers('1')).json()
        e.require(blocked['code'] == 'OWNER_MEMBERSHIP_PROTECTED', 'Expected transfer requirement')
        first = admin.expect('POST', url, 202, payload, headers).json()
        replay = admin.expect('POST', url, 202, payload, headers).json()
        e.require(first['id'] == replay['id'] and first['state'] == 'RUNNING', 'Different cleanup operation')
        victim.expect('GET', '/api/v1/users/me', 401)
        deleted = admin.expect('GET', root + user, 200).json()
        e.require(deleted == dict(current, state='DELETED', version='2'), 'Unexpected tombstone')
        applied = self.sql('auth_db', "SELECT count(*) FROM taska.administrative_deletions a "
                           "JOIN taska.account_deletion_operations o ON a.id=o.administrative_id "
                           "WHERE a.actor_id='%s' AND a.target_id='%s' AND a.state='APPLIED' "
                           "AND o.challenge_id IS NULL" % (operator, user)).strip()
        e.require(applied == '1', 'Missing actor or unexpected challenge')
        return {'adminActorAndNoOtp': 'PASS', 'ownerConflict': 'PASS',
                'versionAndReplay': 'PASS', 'credentialsClosed': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='administrative-deletion', local_cls=AdministrativeDeletionLocal)
