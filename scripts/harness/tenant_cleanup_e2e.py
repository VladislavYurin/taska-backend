"""TAS-474. Close one of two companies using a real owner, mail challenge and native project."""
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from tenant_deletion_e2e import TenantDeletionLocal


class TenantCleanupLocal(TenantDeletionLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        # Keep the fixture's heap and CPU caps. Avoid peak JIT work across eight JVMs.
        env['JAVA_TOOL_OPTIONS'] = env.get('JAVA_TOOL_OPTIONS', '') + ' -XX:TieredStopAtLevel=1'
        if name == 'project-service':
            props['taska.projects.deletion-interval'] = '2s'

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        base = 'ru.taska.b2b.v1.'
        for service in ('auth-service', 'project-service', 'issue-service', 'workflow-service', 'notification-service'):
            self.edge('tenant-service', service, base + 'TenantCleanup/Clean', 'cleanTenantDomain',
                      ['SERVICE'], ['tenant:close'], 'TENANT_CLEANUP')
            self.edge(service, 'tenant-service', base + 'TenantCleanupAuthority/Inspect', 'inspectTenantDeletion',
                      ['SERVICE'], ['tenant:close'], 'TENANT_CLEANUP')
        for issuer, audience, name, method, action in (
                ('project', 'project', 'ProjectDeletionService', 'RecoverDeletion', 'recoverProjectDeletion'),
                ('project', 'issue', 'ProjectResourceCleanupService', 'CleanupProject', 'cleanupProjectResources'),
                ('project', 'workflow', 'ProjectResourceCleanupService', 'CleanupProject', 'cleanupProjectResources'),
                ('issue', 'project', 'ProjectDeletionService', 'InspectDeletion', 'inspectProjectDeletion'),
                ('workflow', 'project', 'ProjectDeletionService', 'InspectDeletion', 'inspectProjectDeletion'),
                ('project', 'tenant', 'QuotaAuthorityService', 'GetQuotaReservation', 'getQuotaReservation'),
                ('project', 'tenant', 'QuotaAuthorityService', 'ReleaseProjectUsage', 'releaseProjectUsage'),
                ('tenant', 'project', 'ProjectQuotaOwnerService', 'Inspect', 'projectQuotaInspect'),
                ('tenant', 'project', 'ProjectQuotaOwnerService', 'Inventory', 'projectQuotaInventory')):
            self.edge(issuer + '-service', audience + '-service', base + name + '/' + method, action,
                      ['SERVICE'], ['write', 'project:delete'], 'PROJECT_CLEANUP')
            self.snapshot['edges'][-1]['serviceIdentities'] = ['project-service']
        self.refresh()

    def before_closure(self, actor, clients):
        self.owned = clients
        for tenant, _ in clients:
            self.sql('notification_db', "INSERT INTO taska.notification_preferences(tenant_id,user_id) "
                     "VALUES('%s','%s');" % (tenant, actor))
            self.sql('workflow_db', "INSERT INTO taska.tenant_workflow_templates(tenant_id,template_id,code,version,"
                     "name,graph_schema_version,graph) SELECT '%s',id,code,version,name,graph_schema_version,graph "
                     "FROM taska.workflow_templates WHERE code='DEFAULT';" % tenant)
        tenant, owner = clients[0]
        t.wait_protected_read(owner, '/api/v1/projects/' + str(uuid.uuid4()), 404)
        owner.expect('POST', '/api/v1/projects', 201, {'projectKey': 'CLS', 'name': 'Owned closing project'},
                     {'Idempotency-Key': str(uuid.uuid4())})
        e.require(self.sql('project_db', "SELECT count(*) FROM taska.projects WHERE tenant_id='%s';" % tenant)
                  .strip() == '1', 'Project fixture missing')

    def scenarios(self):
        result = super().scenarios()
        (tenant, owner), (other, viewer) = self.owned
        deadline = time.monotonic() + 180
        while self.sql('tenant_db', "SELECT lifecycle FROM taska.tenants WHERE id='%s';" % tenant).strip() != 'DELETED':
            if time.monotonic() >= deadline:
                steps = self.sql('tenant_db', "SELECT count(*) FROM taska.tenant_deletion_steps WHERE tenant_id='%s';"
                                 % tenant).strip()
                raise e.Failure('Closure pending after %s domain receipts' % steps)
            time.sleep(2)
        for db, table, suffix, expected in (
                ('tenant', 'tenant_deletion_steps', '', '6'), ('tenant', 'tenant_deletion_dispatch', '', '0'),
                ('tenant', 'tenant_memberships', " AND status <> 'REMOVED'", '0'),
                ('tenant', 'tenant_deletions', " AND state='SUCCEEDED'", '1'),
                ('auth', 'tenant_sessions', ' AND revoked_at IS NULL', '0'),
                ('project', 'projects', '', '0'), ('project', 'project_deletion_operations', " AND state='SUCCEEDED'", '1'),
                ('workflow', 'workflows', '', '0'), ('workflow', 'tenant_workflow_templates', '', '0'),
                ('notification', 'notification_preferences', '', '0')):
            count = self.sql(db + '_db', "SELECT count(*) FROM taska.%s WHERE tenant_id='%s'%s;"
                             % (table, tenant, suffix)).strip()
            e.require(count == expected, 'Unexpected closure result in ' + table)
        viewer.expect('GET', '/api/v1/tenants/' + other, 200)
        e.require(self.sql('notification_db', "SELECT count(*) FROM taska.notification_preferences WHERE tenant_id='%s';"
                           % other).strip() == '1', 'Other company affected')
        result.update(nativeCleanup='PASS', sessionRevoked='PASS', receipts='PASS', otherPreferences='PASS')
        return result


if __name__ == '__main__':
    t.main(scenario='tenant-cleanup', local_cls=TenantCleanupLocal)
