"""Безопасное ожидание существующей принятой доставки без повторения неизвестного SMTP."""
import json
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

import e2e as e
from notification_delivery_e2e import NotificationDeliveryLocal

TENANT = '11111111-1111-4111-8111-111111111111'
DELIVERY = '22222222-2222-4222-8222-222222222222'


def state(status='ACCEPTED', error='TEMPORARY', sending=False, accepted=True, attempts=1):
    return dict(status=status, error=error, sending=sending, accepted=accepted, attempts=attempts)


class AcceptedDeliveryRetryTest(TestCase):
    def fixture(self, states):
        local = object.__new__(NotificationDeliveryLocal)
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        local.dir = Path(work.name)
        rows = iter(states)

        def read(database, statement):
            self.assertEqual('notification_db', database)
            self.assertTrue(statement.startswith('SELECT '))
            self.assertIn(TENANT, statement)
            self.assertIn(DELIVERY, statement)
            return json.dumps(next(rows))

        local.sql = Mock(side_effect=read)
        local.run_worker = Mock()
        return local

    def test_temporary_deferrals_resume_the_existing_queue_without_resetting_state(self):
        local = self.fixture([state(attempts=1), state(attempts=2),
                              state('DELIVERED', None, attempts=3)])
        with patch('notification_delivery_e2e.time.monotonic', return_value=0), \
                patch('notification_delivery_e2e.time.sleep'):
            local.finish_accepted_retry(TENANT, DELIVERY)
        self.assertEqual(2, local.run_worker.call_count)
        local.run_worker.assert_called_with(TENANT)
        self.assertEqual(3, local.sql.call_count)

    def test_delivered_job_is_not_sent_again(self):
        local = self.fixture([state('DELIVERED', None)])
        with patch('notification_delivery_e2e.time.monotonic', return_value=0):
            local.finish_accepted_retry(TENANT, DELIVERY)
        local.run_worker.assert_not_called()

    def test_terminal_denial_and_lost_acceptance_do_not_trigger_worker(self):
        for row in [state('CANCELLED', 'CHANNEL_DISABLED'), state('FAILED', 'ATTEMPTS_EXHAUSTED'),
                    state('PENDING'), state(accepted=False)]:
            with self.subTest(row=row):
                local = self.fixture([row])
                with patch('notification_delivery_e2e.time.monotonic', return_value=0), \
                        self.assertRaises(e.Failure):
                    local.finish_accepted_retry(TENANT, DELIVERY)
                local.run_worker.assert_not_called()

    def test_unknown_smtp_outcome_requires_reconciliation(self):
        local = self.fixture([state(sending=True)])
        with patch('notification_delivery_e2e.time.monotonic', return_value=0), \
                self.assertRaises(e.Blocked):
            local.finish_accepted_retry(TENANT, DELIVERY)
        local.run_worker.assert_not_called()

    def test_late_success_does_not_pass_the_budget(self):
        local = self.fixture([state('DELIVERED', None)])
        with patch('notification_delivery_e2e.time.monotonic', side_effect=[0, 0, 60]), \
                self.assertRaises(e.Blocked):
            local.finish_accepted_retry(TENANT, DELIVERY)
        local.run_worker.assert_not_called()
