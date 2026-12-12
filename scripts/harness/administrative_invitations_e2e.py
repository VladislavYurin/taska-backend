"""TAS-568. Приглашения из административной сессии, только собственные базы и SMTP."""

import time
from urllib.parse import urlencode

import e2e as e
import trusted_rpc_e2e as t
from tenant_invitation_admission_e2e import invitation_store
from tenant_invitation_lifecycle_e2e import InvitationLifecycleLocal
from tenant_rename_e2e import TenantRenameLocal


class AdministrativeInvitationsLocal(InvitationLifecycleLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        self.edge('api-gateway', 'auth-service', 'ru.taska.b2b.v1.AuthSessionService/CreateTenantSession',
                  'createTenantSession', ['WEB_GLOBAL'], ['tenants:select'], mode='NONE')
        self.edge('tenant-service', 'auth-service',
                  'ru.taska.b2b.v1.InvitationAccountService/CheckAdministrativeInviter',
                  'checkAdministrativeInviter', ['SERVICE'], ['invitation:issuer'], 'membership')
        self.refresh()

    def scenarios(self):
        start = e.ASSERTIONS
        owner, ((tenant, ordinary), (foreign, _)) = self.seed()
        self.sql('billing_db', """
            INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
            SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
            WHERE id='00000000-0000-8000-8000-000000000001';""" % tenant)
        route = '/api/v1/tenants/' + tenant + '/invitations'
        t.wait_protected_read(ordinary, route, 200)
        actor = TenantRenameLocal.user(self, 'platform@harness.invalid', 'GLOBAL_ADMIN')
        weak = TenantRenameLocal.web_client(self, actor)
        operator = TenantRenameLocal.web_client(self, actor, assurance='ADMIN_EMAIL_MFA')
        select = '/api/v1/auth/tenant-sessions'
        weak.expect('POST', select, 403, {'tenantId': tenant}, self.headers())
        session = operator.expect('POST', select, 201, {'tenantId': tenant}, self.headers()).json()
        e.require(session.get('administrative'), 'Сессия не административная')
        admin = e.Http(self.state['origin'], session['accessToken'], timeout=45)
        admin.expect('GET', '/api/v1/tenants/' + foreign + '/invitations', 403)
        self.set_config('INVITATIONS', 'false', 2, owner)
        body, key = self.invitation('first@harness.invalid'), self.headers()
        ordinary.expect('POST', route, 403, body, self.headers())
        first = admin.expect('POST', route, 201, body, key).json()
        replay = admin.expect('POST', route, 201, body, key).json()
        e.require(first['id'] == replay['id'] and first['createdBy'] == actor
                  and self.counts() == '1|0|1|1', 'Нет однократного выпуска от имени администратора')
        e.require(self.sql('tenant_db', """SELECT count(*) FROM taska.tenant_memberships WHERE user_id='%s';"""
                           % actor).strip() == '0', 'Появилось фиктивное членство')
        e.require(self.sql('tenant_db', """SELECT count(*) FROM taska.administrative_request_audit
                  WHERE tenant_id='%s' AND actor_id='%s' AND action='createTenantInvitation'
                  AND result='SUCCEEDED';""" % (tenant, actor)).strip() != '0', 'Нет аудита отправителя')
        recipient, client = self.create_account('accept@harness.invalid')
        accepted, token = self.issue(admin, tenant, 'accept@harness.invalid')
        accept = '/api/v1/tenant-invitations/accept'
        member = client.expect('POST', accept, 200, {'token': token}, self.headers()).json()['membership']
        e.require(member['userId'] == recipient and self.quota(accepted) == 'ACCEPTED|COMMITTED|1|2',
                  'Получатель не занял зарезервированное место')
        page = admin.expect('GET', route + '?limit=1', 200).json()
        next_page = admin.expect('GET', route + '?' + urlencode({'cursor': page['nextCursor']}), 200).json()
        e.require(next_page['items'][0]['id'] == first['id'], 'Курсор пропустил запись')
        ordinary.expect('GET', route + '?' + urlencode({'cursor': page['nextCursor']}), 400)
        _, blocked = self.create_account('revoked@harness.invalid')
        pending, revoked_token = self.issue(admin, tenant, 'revoked@harness.invalid')
        queued = self.queue(admin, tenant, 'queued@harness.invalid')['id']
        self.delivery_count(queued, 1)
        self.sql('auth_db', "UPDATE taska.users SET global_role='USER' WHERE id='%s';" % actor)
        e.require(admin.request('GET', route).status in (401, 403), 'Снятая роль сохранила доступ')
        blocked.expect('POST', accept, 404, {'token': revoked_token}, self.headers())
        same = client.expect('POST', accept, 200, {'token': token}, self.headers()).json()['membership']
        e.require(same['userId'] == recipient and same['version'] == member['version']
                  and self.quota(accepted) == 'ACCEPTED|COMMITTED|1|2',
                  'Повтор после снятия роли изменил уже принятое членство')
        self.run_worker(tenant)
        e.require(not self.emails('queued@harness.invalid'), 'Письмо отправлено после снятия полномочий')
        self.sql('tenant_db', """UPDATE taska.invitation_private_dispatch SET expiry_retry_at=clock_timestamp()
                 WHERE invitation_id IN ('%s','%s');""" % (queued, pending))
        deadline = time.monotonic() + 55
        while any(self.quota(item) != 'REVOKED|RELEASED|2|2' for item in (queued, pending)):
            if time.monotonic() >= deadline:
                raise e.Failure('После снятия роли не освобождён резерв')
            time.sleep(1)
        e.require(self.quota(accepted) == 'ACCEPTED|COMMITTED|1|2', 'Отзыв изменил принятое членство')
        return {'assertions': e.ASSERTIONS - start, 'administrativeAdmission': 'PASS',
                'deliveryAndAcceptance': 'PASS', 'roleRevocationAndRelease': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='administrative-invitations',
           local_cls=AdministrativeInvitationsLocal, store_factory=invitation_store)
