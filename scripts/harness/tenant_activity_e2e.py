"""TAS-523. Owned local REST, mTLS, current directory and PostgreSQL."""
from urllib.parse import urlencode

import e2e as e
import trusted_rpc_e2e as t
from tenant_directory_e2e import TenantDirectoryLocal


class ActivityLocal(TenantDirectoryLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'tenant-service',
                  'ru.taska.b2b.v1.TenantService/ListTenantActivity', 'listTenantActivity',
                  ['WEB_TENANT'], ['read'])
        self.refresh()

    def scenarios(self):
        actor, ((tenant, owner), (other, second)) = self.seed()
        path = '/api/v1/tenants/' + tenant
        log = path + '/activity'
        member_id = self.user('activity-member@harness.invalid')
        self.sql('tenant_db', "INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)"
                 " VALUES('%s','%s','MEMBER','ACTIVE');" % (tenant, member_id))
        member = self.web_client(member_id, tenant)
        platform_id = self.user('activity-platform@harness.invalid', 'GLOBAL_ADMIN')
        platform = self.web_client(platform_id, assurance='ADMIN_EMAIL_MFA')
        t.wait_protected_read(owner, path, 200)
        initial = self.uncached(owner.expect('GET', path, 200))
        t.wait_protected_read(owner, log, 200)
        member.expect('GET', log, 403)
        second.expect('GET', log, 403)
        owner.expect('GET', log + '?kind=UNKNOWN', 400)
        owner.expect('GET', log + '?limit=0', 400)
        owner.expect('GET', log + '?limit=1&limit=2', 400)
        key = self.headers(initial['version'])
        changed = owner.expect('PATCH', path, 200, {'name': 'Only in command'}, key).json()
        owner.expect('PATCH', path, 200, {'name': 'Only in command'}, key)
        owner.expect('PATCH', path, 200, {'name': 'Only in command'}, self.headers(changed['version']))
        first = self.uncached(owner.expect('GET', log + '?limit=1', 200))
        item = first['items'][0]
        e.require(item['kind'] == 'TENANT_RENAMED' and item['tenantId'] == tenant
                  and item['target'] == {'type': 'TENANT', 'id': tenant}
                  and item['actor'] == {'userId': actor, 'platformAdmin': False,
                                        'displayName': 'Owned', 'email': 'owned@harness.invalid'}
                  and item['outcome'] == 'SUCCEEDED'
                  and set(item) == {'id', 'tenantId', 'createdAt', 'kind', 'actor', 'target', 'outcome'},
                  'Unexpected activity shape, identity or contact')
        cursor = urlencode({'limit': 1, 'cursor': first['nextCursor']})
        owner.expect('GET', log + '?' + cursor + '&kind=TENANT_RENAMED', 400)
        platform.expect('PATCH', path, 200, {'name': 'Administrative change'}, self.headers(changed['version']))
        rest = self.uncached(owner.expect('GET', log + '?' + cursor, 200))
        e.require([row['kind'] for row in rest['items']] == ['TENANT_CREATED'] and 'nextCursor' not in rest,
                  'Extra history on replay, no-op or concurrent insertion')
        all_rows = self.uncached(owner.expect('GET', log, 200))['items']
        e.require(len(all_rows) == 3 and all(row['tenantId'] == tenant for row in all_rows)
                  and all_rows[1] == item and all_rows[0]['actor'] == {'userId': platform_id, 'platformAdmin': True},
                  'Unexpected platform identity, order or company')
        filtered = self.uncached(owner.expect('GET', log + '?kind=TENANT_RENAMED&actorUserId=' + actor, 200))
        e.require(filtered == {'items': [item]}, 'Activity filter or replay mismatch')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET role='TENANT_ADMIN',version=version+1"
                 " WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member_id))
        admin = self.web_client(member_id, tenant, 2)
        e.require(self.uncached(admin.expect('GET', log, 200))['items'] == all_rows, 'Role did not grant access')
        admin.expect('GET', log + '?' + cursor, 400)
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET role='MEMBER',version=version+1"
                 " WHERE tenant_id='%s' AND user_id='%s';" % (tenant, member_id))
        e.require(admin.request('GET', log).status in (401, 403, 404), 'Stale role can still read activity')
        e.require(len(second.expect('GET', '/api/v1/tenants/' + other + '/activity', 200).json()['items']) == 1,
                  'Activity leaked into another tenant')
        return {'ownerAndCurrentAdmin': 'PASS', 'tenantIsolation': 'PASS', 'filtersAndCursor': 'PASS',
                'administrativeMarker': 'PASS', 'immutableReceipt': 'PASS', 'directoryPrivacy': 'PASS'}


if __name__ == '__main__':
    t.TrustedLocal = ActivityLocal
    t.main()
