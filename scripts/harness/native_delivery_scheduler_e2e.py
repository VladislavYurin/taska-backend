"""TAS-605. Автоматическая доставка приглашений новых компаний в тестовый SMTP."""

import time

import e2e as e
import trusted_rpc_e2e as t
from tenant_invitation_admission_e2e import InvitationAdmissionLocal, invitation_store


class NativeDeliverySchedulerLocal(InvitationAdmissionLocal):
    def smtp_environment(self):
        return {'OWNED_MAILBOX_KEY': self.mailbox_key}

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'notification-service':
            props['notification.native-delivery.scheduler-enabled'] = 'true'
            props['notification.native-delivery.poll-interval'] = '500ms'

    @staticmethod
    def wait_for(read, predicate, failure):
        deadline = time.monotonic() + 85
        while time.monotonic() < deadline:
            value = read()
            if predicate(value):
                return value
            time.sleep(1)
        raise e.Failure(failure)

    def scenarios(self):
        _, companies = self.seed()
        mailbox = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        mailbox.expect('POST', '/', 200, {'fail': 1})
        addresses = ['first-company@harness.invalid', 'second-company@harness.invalid']
        deliveries = []
        e.require(len(companies) == len(addresses), 'Ожидались две тестовые компании')
        for (tenant, client), address in zip(companies, addresses):
            self.sql('billing_db', """
                INSERT INTO taska.subscriptions(tenant_id,selected_plan_version_id,selected_terms_snapshot,mode)
                SELECT '%s',id,to_jsonb(p),'FREE' FROM taska.catalog_plan_versions p
                WHERE id='00000000-0000-8000-8000-000000000001';""" % tenant)
            path = '/api/v1/tenants/' + tenant + '/invitations'
            t.wait_protected_read(client, path, 200)
            invite = client.expect('POST', path, 201, self.invitation(address), self.headers()).json()
            deliveries.append((tenant, invite['id']))

        for tenant, invite in deliveries:
            self.wait_for(lambda: self.sql('notification_db', """
                SELECT status FROM taska.invitation_email_deliveries
                WHERE tenant_id='%s' AND identity_id='%s';""" % (tenant, invite)).strip(),
                lambda status: status == 'DELIVERED', 'Планировщик не доставил письмо компании')

        stats = mailbox.expect('GET', '/', 200).json()
        messages = mailbox.expect('GET', '/messages', 200,
                                  headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()
        e.require(len(messages) == 2 and all(
            sum(address in message['to'] for message in messages) == 1 for address in addresses
        ), 'Ожидалось ровно одно письмо на адрес каждой компании')
        attempts = [row['messageId'] for row in stats['attempts']]
        accepted = [row['messageId'] for row in stats['accepted']]
        e.require(len(attempts) == 3 and len(set(accepted)) == 2 and
                  attempts.count(attempts[0]) == 2 and attempts[0] in accepted,
                  'Повтор SMTP потерял идентификатор или создал дубль')
        return {'newCompanyInvitations': 'PASS', 'smtpRetryWithoutDuplicate': 'PASS'}


if __name__ == '__main__':
    t.main(description=__doc__, scenario='native-delivery-scheduler',
           local_cls=NativeDeliverySchedulerLocal, store_factory=invitation_store)
