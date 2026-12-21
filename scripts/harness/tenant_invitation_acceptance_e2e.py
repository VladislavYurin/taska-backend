"""TAS-336. Принятие приглашения через REST и собственный тестовый SMTP."""

import base64
import re
import secrets
import time
import uuid

import e2e as e
import trusted_rpc_e2e as t
from account_profile_e2e import AccountProfileLocal
from tenant_invitation_admission_e2e import InvitationAdmissionLocal, invitation_store


class InvitationAcceptanceLocal(InvitationAdmissionLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest', ['WEB_GLOBAL'],
                  ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        self.edge('project-service', 'tenant-service',
                  'ru.taska.b2b.v1.TenantMembershipService/BatchValidateMemberships',
                  'batchValidateMemberships', ['SERVICE'], ['memberships:read'], 'membership')
        routes = (
            ('api-gateway', 'tenant-service', 'TenantInvitationAccessService/Preview',
             'previewTenantInvitation'),
            ('api-gateway', 'tenant-service', 'TenantInvitationAccessService/BeginRegistration',
             'beginTenantInvitationRegistration'),
            ('api-gateway', 'tenant-service', 'TenantInvitationAccessService/Accept',
             'acceptTenantInvitation'),
            ('api-gateway', 'auth-service', 'InvitationRegistrationService/Register',
             'registerInvitationAccount'),
            ('tenant-service', 'auth-service', 'InvitationRegistrationService/Stage',
             'stageInvitationRegistration'),
            ('tenant-service', 'auth-service', 'InvitationRegistrationService/ResolveInvitee',
             'resolveInvitationInvitee'),
            ('tenant-service', 'auth-service', 'InvitationRegistrationService/Activate',
             'activateInvitationAccount'),
            ('tenant-service', 'project-service', 'InvitationProjectService/ApplyGrant',
             'applyInvitationProjectGrant'),
        )
        for issuer, audience, method, action in routes:
            self.edge(issuer, audience, 'ru.taska.b2b.v1.' + method, action,
                      ['SERVICE'], ['invitation:accept'], 'INVITATION_ACCEPTANCE')
        self.refresh()

    def create_account(self, address):
        user = str(uuid.uuid4())
        self.sql('auth_db', """INSERT INTO taska.users(id,email,display_name,status,global_role)
                 VALUES('%s','%s','Получатель','ACTIVE','USER');""" % (user, address))
        return user, AccountProfileLocal.global_client(self, user)

    def issue(self, admin, tenant, address, *grants):
        path = '/api/v1/tenants/' + tenant + '/invitations'
        invitation = admin.expect('POST', path, 201, self.invitation(address, *grants), self.headers()).json()
        deadline = time.monotonic() + 60
        query = "SELECT status FROM taska.invitation_email_deliveries WHERE identity_id='%s';" % invitation['id']
        while not self.sql('notification_db', query).strip():
            if time.monotonic() >= deadline:
                raise e.Failure('Постановка закрытого письма не завершилась')
            time.sleep(1)
        self.run_worker(tenant)
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        messages = mailbox.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
        pattern = re.escape(self.join_url) + r'\?token=(tki_[A-Za-z0-9_-]{86})\b'
        invitation_id = uuid.UUID(invitation['id']).bytes
        tokens = [match.group(1) for msg in messages if address in msg['to']
                  for match in re.finditer(pattern, msg['body'])
                  if base64.urlsafe_b64decode(match.group(1).removeprefix('tki_') + '==')[16:32] == invitation_id]
        e.require(len(tokens) == 1, 'Для текущего приглашения ожидалась одна ссылка принятия')
        return invitation['id'], tokens[0]

    def active_account_after_preview(self, admin, tenant, public, accept, preview):
        address = 'registered-between-requests@harness.invalid'
        invitation, token = self.issue(admin, tenant, address)
        account = str(uuid.uuid4())
        payload = {'token': token, 'displayName': 'Приглашённый участник',
                   'password': 'Aa!9' + secrets.token_hex(18), 'termsAccepted': True}
        e.require(public.expect('POST', preview, 200, {'token': token}, self.headers())
                  .json()['requiresAccount'] is False, 'Фикстура ожидает адрес без аккаунта')
        self.sql('tenant_db', "UPDATE taska.tenant_invitations SET expires_at=now()+interval '2 minutes'"
                 " WHERE id='%s';" % invitation)
        self.sql('auth_db', """
            CREATE FUNCTION taska.create_owned_active_account() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN
                INSERT INTO taska.users(id,email,display_name,status,global_role)
                VALUES('%s', NEW.email, 'Активный участник', 'ACTIVE', 'USER');
                RETURN NEW;
            END $$;
            CREATE TRIGGER owned_concurrent_account AFTER INSERT ON taska.tenant_invitation_registration_grants
            FOR EACH ROW WHEN (NEW.email='%s') EXECUTE FUNCTION taska.create_owned_active_account();
            """ % (account, address))
        try:
            rejected = public.expect('POST', accept, 401, payload, self.headers()).json()
            e.require(rejected.get('code') == 'AUTHENTICATION_REQUIRED',
                      'Появление активного аккаунта должно потребовать вход в него')
        finally:
            self.sql('auth_db', """
                DROP TRIGGER owned_concurrent_account ON taska.tenant_invitation_registration_grants;
                DROP FUNCTION taska.create_owned_active_account();
                """)
        e.require(public.expect('POST', preview, 200, {'token': token}, self.headers())
                  .json()['requiresAccount'] is True, 'Активный аккаунт скрыт в предпросмотре')
        e.require(self.sql('auth_db', """
            SELECT count(*) FROM taska.tenant_invitation_registration_grants g
            JOIN taska.users u ON lower(btrim(u.email))=g.email
            WHERE g.invitation_id='%s' AND u.id='%s' AND u.status='ACTIVE' AND g.used_user_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM taska.credentials c WHERE c.user_id=u.id);
            """ % (invitation, account)).strip() == '1',
                  'Отклонённая регистрация сменила активный аккаунт, пароль или привязку grant')
        grant_expiry = self.sql('auth_db', "SELECT expires_at FROM taska.tenant_invitation_registration_grants"
                                " WHERE invitation_id='%s';" % invitation).strip()
        invitation_expiry = self.sql('tenant_db', "SELECT expires_at FROM taska.tenant_invitations"
                                     " WHERE id='%s';" % invitation).strip()
        e.require(grant_expiry and grant_expiry == invitation_expiry,
                  'Для короткого приглашения срок регистрации должен совпадать со сроком ссылки')

    def restriction(self, tenant, actor, kind, active=True):
        self.sql('tenant_db', """
            INSERT INTO taska.tenant_restrictions
                (tenant_id,kind,source_id,active,version,reason_code,created_at,resolved_at)
            VALUES('%s','%s','%s',%s,1,'OWNED',now(),%s)
            ON CONFLICT(tenant_id,kind,source_id) DO UPDATE SET active=excluded.active,
            version=taska.tenant_restrictions.version+1,resolved_at=excluded.resolved_at;
            """ % (tenant, kind, actor, str(active).lower(), 'NULL' if active else 'now()'))

    def scenarios(self):
        start = e.ASSERTIONS
        actor, ((tenant, admin), (foreign, external)) = self.seed()
        for company, client in ((tenant, admin), (foreign, external)):
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';""" % company)
            t.wait_protected_read(client, '/api/v1/tenants/' + company + '/invitations', 200)

        preview = '/api/v1/tenant-invitations/preview'
        accept = '/api/v1/tenant-invitations/accept'
        public = e.Http(admin.origin, timeout=30)
        kept, archived = sorted([str(uuid.uuid4()), str(uuid.uuid4())])
        self.sql('project_db', """INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by)
                VALUES('%s','%s','OPEN','Доступный проект','%s'),
                      ('%s','%s','ARCH','Архивный проект','%s');"""
                 % (tenant, kept, actor, tenant, archived, actor))
        address = 'existing@harness.invalid'
        existing, signed = self.create_account(address.upper())
        stranger, wrong = self.create_account('wrong@harness.invalid')
        invitation, token = self.issue(admin, tenant, address,
            {'projectId': kept, 'role': 'VIEWER'}, {'projectId': archived, 'role': 'MEMBER'})
        body = {'token': token}
        public.expect('POST', preview, 400, {'token': 'invalid'}, self.headers())
        other_token = 'tki_' + base64.urlsafe_b64encode(
            uuid.UUID(foreign).bytes + uuid.UUID(invitation).bytes + secrets.token_bytes(32)
        ).decode().rstrip('=')
        public.expect('POST', preview, 404, {'token': other_token}, self.headers())
        response = public.expect('POST', preview, 200, body, self.headers())
        description = response.json()
        e.require(description['requiresAccount'] is True and description['acceptanceOpen'] is True
                  and description['invitedEmailMasked'] != address
                  and set(description) == {'tenantName', 'invitedEmailMasked', 'expiresAt',
                                          'requiresAccount', 'acceptanceOpen', 'acceptanceBlockedReasons'}
                  and description['acceptanceBlockedReasons'] == [],
                  'Предпросмотр раскрыл адрес или потерял клиентские поля')
        e.require('no-store' in next(v for k, v in response.headers.items() if k.lower() == 'cache-control'),
                  'Предпросмотр разрешил сохранять результат')
        public.expect('POST', accept, 401, body, self.headers())
        public.expect('POST', accept, 401, dict(body, displayName='Другой профиль',
            password='Aa!9' + secrets.token_hex(18), termsAccepted=True), self.headers())
        wrong_response = wrong.expect('POST', accept, 422, body, self.headers()).json()
        e.require(wrong_response.get('code') == 'INVITATION_EMAIL_MISMATCH', 'Потерян код другого адреса')
        self.restriction(tenant, actor, 'OWNER_PAUSE')
        e.require(public.expect('POST', preview, 200, body, self.headers()).json()['acceptanceOpen'] is False,
                  'Предпросмотр не объясняет паузу')
        e.require(signed.expect('POST', accept, 403, body, self.headers()).json()['code'] == 'READ_ONLY',
                  'Пауза не закрыла приём')
        self.restriction(tenant, actor, 'PLATFORM_BLOCK')
        reasons = ['OWNER_PAUSE', 'PLATFORM_BLOCK']
        e.require(public.expect('POST', preview, 200, body, self.headers()).json()['acceptanceBlockedReasons']
                  == reasons == signed.expect('POST', accept, 403, body, self.headers()).json()['reasons'],
                  'Предпросмотр и отказ должны называть обе причины')
        restricted = admin.expect('POST', '/api/v1/tenants/' + tenant + '/invitations', 403,
                                  self.invitation('blocked@harness.invalid'), self.headers()).json()
        e.require(sorted(restricted['reasons']) == reasons, 'Ограничения выпуска не перечислены')
        self.restriction(tenant, actor, 'OWNER_PAUSE', False)
        signed.expect('POST', accept, 403, body, self.headers())
        self.restriction(tenant, actor, 'PLATFORM_BLOCK', False)
        self.restriction(tenant, actor, 'FINANCIAL_DISPUTE')
        denied = signed.expect('POST', accept, 403, body, self.headers()).json()
        e.require(denied.get('reasons') == ['PAYMENT_DISPUTE'], 'Dispute did not block acceptance')
        self.restriction(tenant, actor, 'FINANCIAL_DISPUTE', False)
        self.restriction(tenant, actor, 'NONPAYMENT')
        self.sql('project_db', "UPDATE taska.projects SET archived_at=now() WHERE id='%s';" % archived)
        self.sql('project_db', """
            CREATE FUNCTION taska.fail_owned_invitation_grant() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RAISE EXCEPTION 'owned grant temporarily unavailable'; END $$;
            CREATE TRIGGER owned_invitation_retry BEFORE INSERT ON taska.invitation_grant_receipts
            FOR EACH ROW EXECUTE FUNCTION taska.fail_owned_invitation_grant();
            """)
        key = self.headers()
        signed.timeout = 35
        try:
            signed.expect('POST', accept, 503, body, key)
            e.require(self.sql('tenant_db', """SELECT i.state,r.state FROM taska.tenant_invitations i
                JOIN taska.quota_reservations r ON r.id=i.reservation_id WHERE i.id='%s';"""
                % invitation).strip() == 'ACCEPTED|COMMITTED',
                'Сбой Project откатил зафиксированное членство или место')
            e.require(self.sql('project_db', "SELECT count(*) FROM taska.project_members WHERE user_id='%s';"
                    % existing).strip() == '0', 'Сбой квитанции оставил роль без подтверждения')
        finally:
            self.sql('project_db', 'DROP TRIGGER owned_invitation_retry ON taska.invitation_grant_receipts;'
                     'DROP FUNCTION taska.fail_owned_invitation_grant();')
        accepted = signed.expect('POST', accept, 200, body, key).json()
        e.require(accepted['membership']['userId'] == existing and accepted['membership']['tenantId'] == tenant
                  and accepted['grantedProjects'] == [
                      {'projectId': kept, 'projectName': 'Доступный проект', 'role': 'VIEWER'}]
                  and accepted['skippedProjects'] == [{'projectId': archived, 'reason': 'PROJECT_UNAVAILABLE'}],
                  'Восстановление вернуло неполный или неверный результат')
        e.require(signed.expect('POST', accept, 200, body, self.headers()).json() == accepted,
                  'Смена ключа изменила успешный результат')
        wrong.expect('POST', accept, 409, body, self.headers())
        tenant_session, _ = self.member_client(tenant, existing, 1)
        e.require(tenant_session.expect('POST', accept, 200, body, self.headers()).json() == accepted,
                  'Web-сессия компании получила другой результат')
        self.sql('project_db', "DELETE FROM taska.project_members WHERE project_id='%s' AND user_id='%s';"
                 % (kept, existing))
        e.require(signed.expect('POST', accept, 200, body, key).json()['grantedProjects'] == [],
                  'Повтор восстановил снятый проектный доступ')
        e.require(self.sql('tenant_db', """SELECT count(*) FROM taska.quota_effects WHERE
                  resource='SEAT' AND effect_kind='COMMIT' AND resource_id='%s';""" % existing).strip() == '1',
                  'Повтор повторно занял место')
        e.require(self.sql('tenant_db', """SELECT count(*) FROM taska.outbox_events WHERE
                  event_type='TenantMembershipChanged' AND aggregate_id='%s'
                  AND NOT (payload ?| ARRAY['email','token','password']);""" % existing).strip() == '1',
                  'Членство создало лишнее событие или раскрыло закрытые данные')
        e.require(self.sql('auth_db', "SELECT count(*) FROM taska.credentials WHERE user_id IN ('%s','%s');"
                  % (existing, stranger)).strip() == '0', 'Режим существующего аккаунта изменил пароль')
        self.restriction(tenant, actor, 'NONPAYMENT', False)
        self.active_account_after_preview(admin, tenant, public, accept, preview)
        self.set_config('PUBLIC_SIGNUP', 'false', 2, actor)
        new, new_token = self.issue(external, foreign, 'new@harness.invalid')
        fresh = {'token': new_token}
        e.require(public.expect('POST', preview, 200, fresh, self.headers()).json()['requiresAccount'] is False,
                  'Новый адрес ошибочно требует аккаунт')
        details = dict(fresh, displayName='Новый участник', password='Aa!9' + secrets.token_hex(18), termsAccepted=True)
        public.expect('POST', accept, 400, dict(details, termsAccepted=False), self.headers())
        weak = public.expect('POST', accept, 400, dict(details, password='a1!' + secrets.token_hex(12)),
                             self.headers()).json()
        e.require(weak['details']['reason'] == 'PASSWORD_UPPER_REQUIRED'
                  and weak['violations'][0]['field'] == 'password'
                  and self.sql('auth_db', "SELECT count(*) FROM taska.users WHERE email='new@harness.invalid';")
                  .strip() == '0', 'Отказ политики пароля изменил аккаунт или потерял причину')
        self.sql('tenant_db', """
            CREATE FUNCTION taska.reject_owned_invitation_acceptance() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RETURN NULL; END $$;
            CREATE TRIGGER owned_acceptance_rollback BEFORE UPDATE OF state ON taska.tenant_invitations
            FOR EACH ROW WHEN (NEW.state='ACCEPTED')
            EXECUTE FUNCTION taska.reject_owned_invitation_acceptance();
            """)
        try:
            response = public.expect('POST', accept, 422, details, self.headers()).json()
            e.require(response.get('code') == 'INVITATION_EXPIRED', 'Отклонение записи потеряло код истечения')
            e.require(self.sql('tenant_db', """SELECT i.state,r.state FROM taska.tenant_invitations i
                JOIN taska.quota_reservations r ON r.id=i.reservation_id WHERE i.id='%s';"""
                % new).strip() == 'PENDING|ACTIVE', 'Отклонение записи изменило приглашение или резерв')
            e.require(self.sql('auth_db', """
                SELECT u.status FROM taska.users u JOIN taska.tenant_invitation_registration_grants g
                    ON g.used_user_id=u.id WHERE g.invitation_id='%s';""" % new).strip() == 'INVITED',
                      'Auth активировал пользователя до фиксации членства')
        finally:
            self.sql('tenant_db', """
                DROP TRIGGER owned_acceptance_rollback ON taska.tenant_invitations;
                DROP FUNCTION taska.reject_owned_invitation_acceptance();
                """)
        e.require(public.expect('POST', preview, 200, fresh, self.headers()).json()['requiresAccount'] is False,
                  'Незавершённая регистрация требует входа в ещё не активированный аккаунт')
        pending_user = self.sql('auth_db', """
            SELECT used_user_id FROM taska.tenant_invitation_registration_grants
            WHERE invitation_id='%s';""" % new).strip()
        self.sql('tenant_db', """UPDATE taska.tenant_invitations SET issued_at=now()-interval '2 hours',
                 expires_at=now()-interval '1 hour' WHERE id='%s';""" % new)
        public.expect('POST', preview, 422, fresh, self.headers())
        original = new
        new, new_token = self.issue(external, foreign, 'new@harness.invalid')
        details = dict(details, token=new_token, displayName='Другое имя')
        e.require(public.expect('POST', preview, 200, {'token': new_token}, self.headers())
                  .json()['requiresAccount'] is False,
                  'Замена истёкшего приглашения требует входа в аккаунт INVITED')
        public.expect('POST', accept, 401, dict(details, password='Other9!' + secrets.token_hex(18)), self.headers())
        e.require(self.sql('auth_db', """
            SELECT count(*) FROM taska.tenant_invitation_registration_grants
            WHERE invitation_id='%s' AND used_user_id IS NOT NULL;""" % new).strip() == '0',
                  'Запрос с неверным паролем изменил новый grant')
        self.sql('auth_db', """
            CREATE FUNCTION taska.fail_owned_invitation_activation() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RAISE EXCEPTION 'owned activation temporarily unavailable'; END $$;
            CREATE TRIGGER owned_activation_retry BEFORE UPDATE OF activated_at
            ON taska.tenant_invitation_registration_grants
            FOR EACH ROW EXECUTE FUNCTION taska.fail_owned_invitation_activation();
            """)
        try:
            public.expect('POST', accept, 503, details, self.headers())
            e.require(self.sql('auth_db', """
                SELECT u.status FROM taska.users u JOIN taska.tenant_invitation_registration_grants g
                    ON g.used_user_id=u.id WHERE g.invitation_id='%s';""" % new).strip() == 'INVITED',
                      'Сбой auth оставил активный аккаунт без квитанции')
        finally:
            self.sql('auth_db', """
                DROP TRIGGER owned_activation_retry ON taska.tenant_invitation_registration_grants;
                DROP FUNCTION taska.fail_owned_invitation_activation();
                """)
        fresh_acceptance = public.expect('POST', accept, 200, details, self.headers()).json()
        user = fresh_acceptance['membership']['userId']
        e.require(user == pending_user and fresh_acceptance['membership']['tenantId'] == foreign
                  and fresh_acceptance['grantedProjects'] == [] and fresh_acceptance['skippedProjects'] == [],
                  'Приглашение без проектов не завершило членство')
        e.require(self.sql('auth_db', """
            SELECT u.status,c.credential_type,(g.terms_accepted_at IS NOT NULL)::text,u.display_name
            FROM taska.users u JOIN taska.credentials c ON c.user_id=u.id
                JOIN taska.tenant_invitation_registration_grants g ON g.used_user_id=u.id
            WHERE g.invitation_id='%s' AND u.id='%s';""" % (new, user)).strip() == 'ACTIVE|PASSWORD|true|Новый участник',
                  'Продолжение регистрации не активировало аккаунт или изменило прежнее имя')
        e.require(self.sql('auth_db', """
            SELECT count(*) FROM taska.tenant_invitation_registration_grants
            WHERE used_user_id='%s' AND invitation_id IN ('%s','%s');"""
            % (user, original, new)).strip() == '2', 'Замена приглашения подменила аккаунт')
        e.require(public.expect('POST', accept, 200, details, self.headers()).json() == fresh_acceptance,
                  'Повтор новой регистрации изменил квитанцию')
        public.expect('POST', accept, 401, dict(details, password='Other9!' + secrets.token_hex(18)), self.headers())

        concurrent_user, concurrent_client = self.create_account('concurrent@harness.invalid')
        concurrent, concurrent_token = self.issue(external, foreign, 'concurrent@harness.invalid')
        self.sql('tenant_db', """INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
                VALUES('%s','%s','MEMBER','SUSPENDED');""" % (foreign, concurrent_user))
        suspended = concurrent_client.expect('POST', accept, 409,
            {'token': concurrent_token}, self.headers()).json()
        e.require(suspended['code'] == 'INVALID_STATE' and suspended['reasons'] == ['MEMBERSHIP_SUSPENDED']
                  and self.sql('tenant_db', """SELECT i.state,r.state,m.status FROM taska.tenant_invitations i
                      JOIN taska.quota_reservations r ON r.id=i.reservation_id
                      JOIN taska.tenant_memberships m ON m.tenant_id=i.tenant_id AND m.user_id='%s'
                      WHERE i.id='%s';""" % (concurrent_user, concurrent)).strip() == 'PENDING|ACTIVE|SUSPENDED',
                  'Приостановленное членство изменилось или израсходовало приглашение')
        self.sql('tenant_db', "UPDATE taska.tenant_memberships SET status='ACTIVE' "
                 "WHERE tenant_id='%s' AND user_id='%s';" % (foreign, concurrent_user))
        existing_member = concurrent_client.expect('POST', accept, 200,
            {'token': concurrent_token}, self.headers()).json()
        e.require(existing_member['membership']['userId'] == concurrent_user
                  and existing_member['membership']['version'] == '1'
                  and self.sql('tenant_db', """SELECT r.state FROM taska.tenant_invitations i
                      JOIN taska.quota_reservations r ON r.id=i.reservation_id WHERE i.id='%s';"""
                      % concurrent).strip() == 'RELEASED',
                  'Существующее членство изменилось или лишний резерв не освободился')
        expired, expired_token = self.issue(external, foreign, 'expired@harness.invalid')
        self.sql('tenant_db', """UPDATE taska.tenant_invitations SET issued_at=now()-interval '2 hours',
                 expires_at=now()-interval '1 hour' WHERE id='%s';""" % expired)
        public.expect('POST', preview, 422, {'token': expired_token}, self.headers())
        revoked, revoked_token = self.issue(external, foreign, 'revoked@harness.invalid')
        self.sql('tenant_db', "UPDATE taska.tenant_invitations SET state='REVOKED' WHERE id='%s';" % revoked)
        public.expect('POST', preview, 404, {'token': revoked_token}, self.headers())
        deleting, deleting_token = self.issue(admin, tenant, 'wrong@harness.invalid')
        deleting_body = {'token': deleting_token}
        self.sql('tenant_db', "UPDATE taska.tenants SET lifecycle='DELETING' WHERE id='%s';" % tenant)
        closed = public.expect('POST', preview, 200, deleting_body, self.headers()).json()
        refusal = wrong.expect('POST', accept, 403, deleting_body, self.headers()).json()
        e.require(closed['acceptanceOpen'] is False
                  and closed['acceptanceBlockedReasons'] == ['TENANT_DELETING']
                  and refusal['code'] == 'READ_ONLY' and refusal['reasons'] == closed['acceptanceBlockedReasons'],
                  'Предпросмотр и отказ должны указывать, что компания удаляется')
        e.require(self.sql('tenant_db', """
            SELECT i.state,r.state,EXISTS(SELECT 1 FROM taska.tenant_memberships m
                  WHERE m.tenant_id=i.tenant_id AND m.user_id='%s') FROM taska.tenant_invitations i
            JOIN taska.quota_reservations r ON r.tenant_id=i.tenant_id AND r.id=i.reservation_id
            WHERE i.id='%s';""" % (stranger, deleting)).strip() == 'PENDING|ACTIVE|f',
                  'Запрет приёма в удаляемую компанию изменил приглашение, резерв или членство')
        return {'assertions': e.ASSERTIONS - start, 'previewAndRestrictions': 'PASS',
                'deletingTenantRefusal': 'PASS',
                'existingAndNewIdentity': 'PASS', 'partialAuthAndProjectRetry': 'PASS',
                'replacementInvitationResumesRegistration': 'PASS',
                'activeAccountRaceAndGrantExpiry': 'PASS',
                'oneSeatAcrossReplays': 'PASS', 'privateJoinLink': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='tenant-invitation-acceptance',
           local_cls=InvitationAcceptanceLocal, store_factory=invitation_store)
