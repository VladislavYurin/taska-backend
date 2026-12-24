"""TAS-326: owned native workers through signed mTLS RPC and a private fake SMTP server.

Includes TAS-325 inbox regression. No shared stage, real mailbox or Telegram API calls.
Private producer success is tested with PostgreSQL/fake source integration, not claimed here.
"""
import json
import secrets
import time
import uuid
from pathlib import Path
import e2e as e
import trusted_rpc_e2e as t
from notification_inbox_e2e import NotificationInboxLocal

class NotificationDeliveryLocal(NotificationInboxLocal):
    def __init__(self, *args):
        super().__init__(*args)
        self.mailbox_key = secrets.token_urlsafe(32)

    def smtp_environment(self):
        return {'OWNED_MAILBOX_KEY': self.mailbox_key}

    def mailbox(self):
        control = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        control.expect('GET', '/messages', 403)
        return control.expect('GET', '/messages', 200, headers={'X-Owned-Mailbox-Key': self.mailbox_key}).json()

    def compose(self, *args, timeout=600, input_text=None):
        if self.compose_file.exists() and args and args[0] in ('create', 'up'):
            config = json.loads(self.compose_file.read_text())
            if 'fake-smtp' not in config['services']:
                config['services']['fake-smtp'] = {
                    'image': 'python:3.13-alpine', 'command': ['python', '/fixture/fake_smtp.py'],
                    'environment': self.smtp_environment(),
                    'volumes': [str(self.root / 'scripts/harness/fake_notification_smtp.py') + ':/fixture/fake_smtp.py:ro'],
                    'ports': ['127.0.0.1::8025'], 'labels': {e.LABEL: self.state['ownerNonce']}, 'networks': ['default']}
                self.compose_file.write_text(json.dumps(config))
            if args[0] == 'up' and 'fake-smtp' not in args:
                args = (*args, 'fake-smtp')
        return super().compose(*args, timeout=timeout, input_text=input_text)

    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        env['APP_PRODUCT_NAME'] = 'Owned Ladzu 10%'
        # Снижаем рабочий набор восьми JVM собственного функционального контура.
        env['JAVA_TOOL_OPTIONS'] = env.get('JAVA_TOOL_OPTIONS', '') + ' -Xmx192m -XX:+UseSerialGC -XX:TieredStopAtLevel=1'
        if name == 'notification-service':
            props.update({'spring.mail.host': 'fake-smtp', 'spring.mail.port': '2525',
                          'spring.mail.properties.mail.smtp.auth': 'false',
                          'spring.mail.properties.mail.smtp.starttls.enable': 'false',
                          'notification.email.from': 'owned@harness.invalid',
                          'notification.native-delivery.scheduler-enabled': 'false'})

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for purpose in ('NOTIFICATION_DELIVERY', 'outbox'):
            for method, action, mode in (('RunTenant', 'runTenantNotificationDelivery', 'BOUND'), ('RunAccount', 'runAccountNotificationDelivery', 'NONE')):
                self.edge('notification-service', 'notification-service', 'ru.taska.b2b.v1.NotificationDeliveryService/' + method,
                          action, ['SERVICE'], ['notifications:deliver'], purpose, mode)
        self.refresh()

    def run_worker(self, tenant, **params):
        return self.probe('runTenant', 'notification-service', tenant=tenant,
                          purpose=params.pop('purpose', 'NOTIFICATION_DELIVERY'), **params)

    def finish_accepted_retry(self, tenant, delivery_id, timeout=60):
        """Ожидает принятую доставку; не повторяет неизвестный результат SMTP или окончательный отказ."""
        tenant, delivery_id = str(uuid.UUID(tenant)), str(uuid.UUID(delivery_id))
        deadline = time.monotonic() + timeout
        observed = []
        while time.monotonic() < deadline:
            raw = self.sql('notification_db',
                "SELECT json_build_object('status',status,'error',last_error,"
                "'sending',sending_at IS NOT NULL,'accepted',accepted_at IS NOT NULL,'attempts',attempts) "
                "FROM taska.notification_delivery_requests WHERE tenant_id='%s' AND id='%s';"
                % (tenant, delivery_id)).strip()
            e.require(bool(raw), 'Accepted delivery disappeared')
            state = json.loads(raw)
            observed.append(state)
            e.private_json(self.dir / 'accepted-retry-state.json', {'states': observed})
            if time.monotonic() >= deadline:
                break
            e.require(state['accepted'], 'Delivery lost its recorded acceptance')
            if state['sending']:
                raise e.Blocked('SMTP outcome is ambiguous; reconciliation is required')
            if state['status'] == 'DELIVERED':
                return
            e.require(state['status'] == 'ACCEPTED' and state['error'] == 'TEMPORARY',
                      'Accepted delivery cannot resume: status=%s error=%s'
                      % (state['status'], state['error']))
            # Worker сам проверяет due/lease/attempt limit; эти поля не сбрасываются.
            self.run_worker(tenant)
            time.sleep(1)
        raise e.Blocked('Accepted delivery did not converge within the retry budget')

    def scenarios(self):
        report = super().scenarios()
        # Named B scope remains active after the inherited A revocation scenarios.
        report.update(self.delivery_scenarios())
        return report

    def delivery_scenarios(self):
        report = {}
        tenant = self.notification_fixture['tenant_b']
        project = self.notification_fixture['project_b']
        user = self.notification_fixture['recipient']
        owner = self.sql('tenant_db', "SELECT owner_id FROM taska.tenants WHERE id='%s';" % tenant).strip()
        self.sql('tenant_db', "UPDATE taska.tenants SET name='Owned Taska Notifications B' WHERE id='%s';" % tenant)
        self.flag(owner, 'EMAIL', True, 101)
        self.flag(owner, 'INBOX', True, 101)
        self.sql('notification_db', "INSERT INTO taska.notification_preferences(tenant_id,user_id,email_enabled,in_app_enabled,telegram_enabled) VALUES('%s','%s',true,true,false) ON CONFLICT(tenant_id,user_id) DO UPDATE SET email_enabled=true,in_app_enabled=true,telegram_enabled=false;UPDATE taska.notification_delivery_requests SET status='CANCELLED' WHERE status IN ('PENDING','ACCEPTED');UPDATE taska.account_message_deliveries SET status='CANCELLED' WHERE status IN ('PENDING','ACCEPTED');" % (tenant, user))
        control = e.Http('http://' + self.compose('port', 'fake-smtp', '8025').strip())
        control.expect('POST', '/', 200, {'fail': 1})
        event = self.event(tenant, project, user)
        before = int(self.sql('notification_db', 'SELECT count(*) FROM taska.notifications;').strip())
        admitted = self.publish(event)
        e.require(admitted['deliveries'] == 1 and admitted['inbox'] == 1, 'Expected one email and inbox admission')
        self.run_worker(tenant)
        query = "SELECT id,status FROM taska.notification_delivery_requests WHERE tenant_id='%s' AND source_event_id='%s';" % (tenant, event['id'])
        delivery_id, status = self.sql('notification_db', query).strip().split('|')
        e.require(status == 'ACCEPTED', 'SMTP failure was not an accepted retry')
        first = control.expect('GET', '/', 200).json()
        e.require(len(first['attempts']) == 1 and not first['accepted'], 'Fake failure counted as sent')
        self.flag(owner, 'EMAIL', False, 102)
        self.sql('notification_db', "UPDATE taska.notification_delivery_requests SET next_attempt_at=now()-interval '1 second' WHERE id='%s';" % delivery_id)
        self.finish_accepted_retry(tenant, delivery_id)
        after = control.expect('GET', '/', 200).json()
        e.require(all(row['htmlAlternative'] for row in after['attempts']), 'Missing HTML on retry')
        e.require(len(after['attempts']) == 2 and len(after['accepted']) == 1 and after['attempts'][0]['messageId'] == after['attempts'][1]['messageId'], 'SMTP retry lost stable identity')
        activity = self.mailbox()[0]
        e.require('New notification' in activity['subject']
                  and 'Company: “Owned Taska Notifications B”.' in activity['body']
                  and tenant not in activity['body'], 'Project email lost its scoped company name')
        e.require(int(self.sql('notification_db', 'SELECT count(*) FROM taska.notifications;').strip()) == before + 1, 'Retry duplicated inbox')
        report['signedWorkerSmtpRetryAndStableMessageId'] = 'PASS'
        self.run_worker(tenant)
        e.require(control.expect('GET', '/', 200).json() == after, 'Completed delivery sent again')
        self.flag(owner, 'EMAIL', True, 103)
        blocked = self.event(tenant, project, user)
        self.publish(blocked)
        self.sql('project_db', "DELETE FROM taska.project_members WHERE tenant_id='%s' AND project_id='%s' AND user_id='%s';" % (tenant, project, user))
        self.run_worker(tenant)
        e.require(self.sql('notification_db', "SELECT status FROM taska.notification_delivery_requests WHERE tenant_id='%s' AND source_event_id='%s';" % (tenant, blocked['id'])).strip() == 'CANCELLED', 'Revoked project recipient was not suppressed')
        e.require(control.expect('GET', '/', 200).json() == after, 'Revoked recipient received SMTP')
        report['currentProjectRevocationAtSend'] = 'PASS'
        denied = self.run_worker(tenant, purpose='outbox', expectedStatus='PERMISSION_DENIED')
        e.require(denied.get('status') in ('PERMISSION_DENIED', 'UNAUTHENTICATED'), 'Wrong worker purpose accepted')
        report['workerPurposeBoundary'] = 'PASS'
        notice = self.probe('owner', 'billing-service', tenant=tenant, user=owner, eventId=str(uuid.uuid4()))
        e.require(notice['deliveries'] == 1, 'Expected one billing email')
        self.run_worker(tenant)
        billing = [m for m in self.mailbox() if 'Billing update' in m['subject']]
        e.require(len(billing) == 1 and billing[0]['htmlAlternative']
                  and 'owned@harness.invalid' in billing[0]['to']
                  and 'Company: “Owned Taska Notifications B”.' in billing[0]['body']
                  and tenant not in billing[0]['body'], 'Billing email lost its scoped company name')
        report['projectAndBillingCompanyNames'] = 'PASS'
        e.require(all('Owned Ladzu 10%' in message['body'] for message in (activity, billing[0])),
                  'SMTP messages ignored the shared product setting')
        report['sharedProductNameAndPreservedCompany'] = 'PASS'
        return report

if __name__ == '__main__':
    t.main(description=__doc__, scenario='notification-delivery', local_cls=NotificationDeliveryLocal)
