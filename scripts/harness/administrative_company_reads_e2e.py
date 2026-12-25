"""TAS-618: административный entitlement, личные отказы и собственный выход.

Только собственные Compose/БД и реальные managed trust проверки.
Отдельная приёмка TAS-618; проектная регрессия TAS-345/602/607 запускается отдельно.
"""
import hashlib
from pathlib import Path
import tempfile
import uuid

import e2e as e
import trusted_rpc_e2e as t
from global_admin_access_e2e import GlobalAdminAccessLocal


class AdministrativeCompanyReadsLocal(GlobalAdminAccessLocal):
    def configure_container(self, name, service):
        super().configure_container(name, service)
        # Восемь JVM делят локальную Docker VM; production heap и deadlines не меняются.
        service['environment']['JAVA_TOOL_OPTIONS'] = (
            '-Xms32m -Xmx192m -XX:ActiveProcessorCount=2 '
            '-XX:ReservedCodeCacheSize=64m -XX:+UseSerialGC -Xss512k')

    def membership(self, tenant, actor):
        return self.sql('tenant_db', """SELECT status||'|'||version
            FROM taska.tenant_memberships WHERE tenant_id='%s' AND user_id='%s';"""
                        % (tenant, actor)).strip()

    def effects(self, tenant, actor):
        return self.sql('tenant_db', """SELECT jsonb_build_array(
            (SELECT count(*) FROM taska.membership_audit WHERE tenant_id='%s' AND actor_id='%s'),
            (SELECT count(*) FROM taska.idempotency_records WHERE tenant_id='%s' AND actor_id='%s'
             AND operation_code='leaveTenant'),
            (SELECT count(*) FROM taska.outbox_events WHERE tenant_id='%s'
             AND aggregate_id='%s' AND event_type='TenantMembershipChanged'));"""
                        % (tenant, actor, tenant, actor, tenant, actor)).strip()

    @staticmethod
    def inactive(response):
        body = response.json()
        e.require(body.get('details', {}).get('code') == 'MEMBERSHIP_INACTIVE',
                  'Личный отказ потерял код MEMBERSHIP_INACTIVE')

    def scenarios(self):
        initial = e.ASSERTIONS
        result = {}
        owner_id, clients = self.seed()
        tenant, ordinary_owner = clients[0]
        for company, _ in clients:
            self.sql('billing_db', """INSERT INTO taska.subscriptions
                (tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';""" % company)
        readiness = [t.wait_protected_read(ordinary_owner, '/api/v1/tenants/' + tenant, 200),
                     t.wait_protected_read(ordinary_owner,
                        '/api/v1/tenants/' + tenant + '/billing/entitlement', 200),
                     t.wait_protected_read(ordinary_owner,
                        '/api/v1/users/me/notification-preferences', 200)]
        e.require(ordinary_owner.expect('GET', '/api/v1/tenants/' + tenant +
                    '/billing/entitlement', 200).json()['tenantId'] == tenant,
                  'Обычный владелец потерял чтение entitlement')
        actor = self.user('tas-618-self-leave@harness.invalid', 'GLOBAL_ADMIN')
        weak = self.web_client(actor)
        weak_denial = weak.expect('GET', '/api/v1/admin/tenants', 403).json()
        e.require(weak_denial.get('details', {}).get('code') == 'MFA_REQUIRED',
                  'Каталог потерял причину незавершённой MFA')
        regular = self.web_client(self.user('tas-618-catalog-denied@harness.invalid'))
        regular_denial = regular.expect('GET', '/api/v1/admin/tenants', 403).json()
        e.require(regular_denial.get('details', {}).get('code') == 'SCOPE_DENIED',
                  'Каталог потерял причину недостаточной роли')
        web = self.web_client(actor, assurance='ADMIN_EMAIL_MFA')
        credentials = web.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                 {'tenantId': tenant}, self.headers()).json()
        e.require(credentials['administrative'], 'Проверка идёт вне административной сессии')
        client = e.Http(self.state['origin'], credentials['accessToken'], timeout=60)
        root = '/api/v1/tenants/' + tenant
        route = root + '/leave'
        before = self.effects(tenant, actor)
        entitlement = client.expect('GET', root + '/billing/entitlement', 200).json()
        e.require(entitlement['tenantId'] == tenant and not self.membership(tenant, actor),
                  'Entitlement подменил компанию или создал членство')
        for personal in ('/api/v1/notifications', '/api/v1/users/me/notification-preferences'):
            self.inactive(client.expect('GET', personal, 403))
        self.inactive(client.expect('POST', '/api/v1/notifications/read-all', 403))
        self.inactive(client.expect('PATCH', '/api/v1/users/me/notification-preferences',
                                    403, {'emailEnabled': False}))
        e.require(self.sql('notification_db',
            "SELECT count(*) FROM taska.notification_preferences WHERE user_id='%s';"
            % actor).strip() == '0', 'Отказы создали личные настройки')
        pat = client.expect('POST', '/api/v1/account/tenant-tokens', 403,
                            {'tenantId': tenant, 'name': 'Owned TAS-618',
                             'scopes': ['read'], 'expiresInDays': 7}, self.headers()).json()
        e.require(pat.get('code') == 'SCOPE_DENIED', 'Изменён прежний отказ выпуска PAT')
        self.inactive(client.expect('POST', route, 403, {'confirmed': True}, self.headers()))
        e.require(self.effects(tenant, actor) == before, 'Отказ без членства изменил состояние')
        self.sql('tenant_db', """INSERT INTO taska.tenant_memberships
            (tenant_id,user_id,role,status,version) VALUES('%s','%s','MEMBER','ACTIVE',7);"""
                 % (tenant, actor))
        client.expect('GET', '/api/v1/notifications', 200)
        client.expect('GET', '/api/v1/users/me/notification-preferences', 200)
        client.expect('POST', route, 412, {'confirmed': True}, self.headers(6))
        e.require(self.membership(tenant, actor) == 'ACTIVE|7'
                  and self.effects(tenant, actor) == before, 'Конфликт версии применил выход')
        key = self.headers()
        receipt = client.expect('POST', route, 202, {'confirmed': True}, key).json()
        after = self.effects(tenant, actor)
        replayed = client.expect('POST', route, 202, {'confirmed': True}, key).json()
        e.require(receipt == replayed, 'Повтор выхода изменил квитанцию')
        e.require(self.membership(tenant, actor) == 'REMOVED|8', 'Выход не изменил членство один раз')
        e.require(self.effects(tenant, actor) == after, 'Повтор выхода создал новый эффект')
        e.require(after.replace(' ', '') == '[1,1,1]', 'Выход не атомарен или нет единственного outbox')
        self.inactive(client.expect('GET', '/api/v1/notifications', 403))
        client.expect('GET', root + '/billing/entitlement', 200)
        self.sql('tenant_db', """UPDATE taska.tenant_memberships SET status='ACTIVE',
            version=version+1 WHERE tenant_id='%s' AND user_id='%s';""" % (tenant, actor))
        e.require(receipt == client.expect('POST', route, 202, {'confirmed': True}, key).json()
                  and self.membership(tenant, actor) == 'ACTIVE|9'
                  and self.effects(tenant, actor) == after,
                  'Старая квитанция удалила новое членство')
        client.expect('POST', route, 409, {'confirmed': True}, dict(key, **{'If-Match': '"9"'}))
        e.require(self.membership(tenant, actor) == 'ACTIVE|9', 'Коллизия ключа применила команду')
        owner_id = self.sql('tenant_db', "SELECT owner_id FROM taska.tenants WHERE id='%s';" % tenant).strip()
        self.sql('auth_db', "UPDATE taska.users SET global_role='GLOBAL_ADMIN' WHERE id='%s';" % owner_id)
        owner_web = self.web_client(owner_id, assurance='ADMIN_EMAIL_MFA')
        owner_session = owner_web.expect('POST', '/api/v1/auth/tenant-sessions', 201,
                                        {'tenantId': tenant}, self.headers()).json()
        owner_client = e.Http(self.state['origin'], owner_session['accessToken'], timeout=60)
        refusal = owner_client.expect('POST', route, 409, {'confirmed': True}, self.headers()).json()
        e.require(refusal.get('details', {}).get('code') == 'OWNER_MEMBERSHIP_PROTECTED',
                  'Защита владельца потеряна')
        foreign = self.sql('tenant_db', "SELECT id FROM taska.tenants WHERE id<>'%s' LIMIT 1;" % tenant).strip()
        client.expect('GET', '/api/v1/tenants/' + foreign + '/billing/entitlement', 403)
        client.expect('POST', '/api/v1/tenants/' + foreign + '/leave', 403,
                      {'confirmed': True}, self.headers())
        self.sql('tenant_db', "UPDATE taska.tenants SET lifecycle='DELETING' WHERE id='%s';" % foreign)
        catalog = web.expect('GET', '/api/v1/admin/tenants?limit=100', 200).json()
        deleting = next(row for row in catalog['items'] if row['id'] == foreign)
        e.require(deleting['lifecycle'] == 'DELETING' and 'membership' not in deleting,
                  'Каталог скрывает DELETING либо подменяет членство')
        missing = web.expect('POST', '/api/v1/auth/tenant-sessions', 404,
                             {'tenantId': foreign}, self.headers()).json()
        e.require(missing.get('details', {}).get('code') == 'TENANT_NOT_FOUND',
                  'Выбор удаляемой компании имеет неожиданный отказ')
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % actor)
        e.require(client.request('GET', root + '/billing/entitlement').status in (401, 403),
                  'Отзыв роли сохранил entitlement')
        e.require(client.request('POST', route, {'confirmed': True}, self.headers()).status in (401, 403)
                  and self.membership(tenant, actor) == 'ACTIVE|9'
                  and self.effects(tenant, actor) == after, 'Отозванная роль применила выход')
        result.update({'administrativeEntitlementWithoutMembership': 'PASS',
                       'personalMembershipReason': 'PASS', 'selectedWebSelfLeave': 'PASS',
                       'leaveReplayRejoinVersionAndAuthority': 'PASS',
                       'deletingCatalogWithoutSelection': 'PASS',
                       'legacyPatMembershipRefusal': 'PASS',
                       'protectedReadinessAttempts': readiness,
                       'localJvmMaxHeapMiB': 192, 'localJvmProcessors': 2,
                       'assertions': e.ASSERTIONS - initial})
        return result


def store(root):
    directory = Path(tempfile.gettempdir()).resolve() / (
        'taska-administrative-company-reads-' + hashlib.sha256(
            str(root.resolve()).encode()).hexdigest()[:16])
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='administrative-company-reads',
           local_cls=AdministrativeCompanyReadsLocal, store_factory=store)
