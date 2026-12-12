"""TAS-485. Owned global accounts, no tenant membership and a real gateway↔auth RPC."""
import e2e as e
import trusted_rpc_e2e as t
from tenant_rename_e2e import TenantRenameLocal


class GlobalAccountsLocal(TenantRenameLocal):
    def prepare_extra_databases(self):
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['account:write'], mode='NONE')
        for rpc, action in [('GetGlobalAccount', 'getGlobalAccount'),
                            ('ChangeGlobalAccount', 'changeGlobalAccount')]:
            self.edge('api-gateway', 'auth-service',
                      'ru.taska.b2b.v1.AdminUserManagementService/' + rpc,
                      action, ['WEB_GLOBAL'], ['account:write'], mode='NONE')
        self.refresh()

    def scenarios(self):
        # UserInitializer creates an administrator in this disposable database.
        # A second one would make self-demotion a valid operation.
        seeded = self.sql('auth_db', "SELECT id FROM taska.users WHERE status='ACTIVE' "
                          "AND global_role='GLOBAL_ADMIN' AND account_deleted_at IS NULL").strip().splitlines()
        e.require(len(seeded) <= 1, 'Expected one isolated bootstrap administrator at most')
        actor = seeded[0] if seeded else self.user('admin@harness.invalid', 'GLOBAL_ADMIN')
        target = self.user('user@harness.invalid')
        self.sql('auth_db', "UPDATE taska.users SET email_verified_at=now() WHERE id IN ('%s','%s')"
                 % (actor, target))
        scope = ['account:write']
        admin = self.web_client(actor, assurance='ADMIN_EMAIL_MFA', global_scopes=scope)
        weak = self.web_client(actor, global_scopes=scope)
        ordinary = self.web_client(target, global_scopes=scope)
        root = '/api/v1/admin/accounts/'
        path = root + target
        action = path + '/actions'
        block = {'action': 'BLOCK', 'confirmed': True, 'reason': 'Owned account check'}
        t.wait_protected_read(admin, path, 200)
        initial = self.uncached(admin.expect('GET', path, 200))
        e.require(initial == {'userId': target, 'version': '1', 'state': 'ACTIVE', 'role': 'USER'},
                  'Unexpected global view')
        for caller in [ordinary, weak]:
            caller.expect('GET', path, 403)
            caller.expect('POST', action, 403, block, self.headers('1'))
        admin.expect('POST', action, 428, block, {'Idempotency-Key': self.headers('1')['Idempotency-Key']})
        admin.expect('POST', action, 400, dict(block, confirmed=False), self.headers('1'))
        mutation = self.headers('1')
        blocked = self.uncached(admin.expect('POST', action, 200, block, mutation))
        e.require(blocked == dict(initial, state='BLOCKED', version='2'), 'Unexpected block result')
        admin.expect('POST', action, 412, dict(block, action='UNBLOCK'), self.headers('1'))
        admin.expect('POST', action, 409, dict(block, action='UNBLOCK'), mutation)
        active = self.uncached(admin.expect('POST', action, 200, dict(block, action='UNBLOCK'), self.headers('2')))
        e.require(active == dict(initial, version='3'), 'Unexpected unblock result')
        replay = self.uncached(admin.expect('POST', action, 200, block, mutation))
        e.require(replay == blocked and self.uncached(admin.expect('GET', path, 200)) == active,
                  'Replay changed the account')
        admin.expect('POST', root + actor + '/actions', 409, dict(block, action='SET_USER_ROLE'), self.headers('1'))
        for command, version, role in [('SET_GLOBAL_ADMIN_ROLE', 3, 'GLOBAL_ADMIN'), ('SET_USER_ROLE', 4, 'USER')]:
            changed = self.uncached(admin.expect('POST', action, 200, dict(block, action=command),
                                                 self.headers(str(version))))
            e.require(changed == dict(initial, version=str(version + 1), role=role), 'Unexpected role result')
        count = self.sql('auth_db', "SELECT count(*) FROM taska.global_account_audit "
                         "WHERE actor_id='%s' AND target_id='%s'" % (actor, target)).strip()
        e.require(count == '4', 'Incorrect audit actor or effect count')
        return {'adminMfaWithoutMembership': 'PASS', 'blockAndUnblock': 'PASS',
                'conditionalReplay': 'PASS', 'rolesAndLastAdmin': 'PASS', 'actorAudit': 'PASS'}


if __name__ == '__main__':
    t.TrustedLocal = GlobalAccountsLocal
    t.main()
