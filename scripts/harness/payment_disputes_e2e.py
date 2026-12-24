"""TAS-490. Разрешение спора по полученному доказательству PSP на изолированной базе."""
import hashlib
from pathlib import Path
import tempfile
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal
from subscription_refunds_e2e import RefundLocal


class DisputeLocal(BillingProfileLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb, scopes in (('ListDisputes', ['read']), ('RecordDisputeOutcome', ['read', 'write'])):
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb,
                      verb[0].lower() + verb[1:], ['WEB_TENANT', 'WEB_GLOBAL'], scopes)
        self.refresh()

    def observed(self, tenant, invoice):
        # The HTTP scenario starts after provider ingestion. ProviderInboxIntegrationTest
        # separately exercises authenticated delivery, account binding and ordering.
        dispute, inbox, proof = (str(uuid.uuid4()) for _ in range(3))
        self.sql('billing_db', f"""
          BEGIN;
          INSERT INTO taska.disputes(id,tenant_id,invoice_id,payment_id,allocation_id,external_reference,
                   amount_minor,currency,state,opened_at)
            SELECT '{dispute}',tenant_id,invoice_id,payment_fact_id,id,'owned-dispute',amount_minor,'EUR','OPEN',now()
              FROM taska.payment_allocations WHERE tenant_id='{tenant}' AND invoice_id='{invoice}';
          INSERT INTO taska.provider_pay_routes(provider,provider_account_id,environment,provider_payment_id,
              tenant_id,invoice_id,operation_id,merchant_profile_version,created_at)
            SELECT p.provider,p.provider_account_id,'TEST',p.external_fact_id,p.tenant_id,i.id,i.operation_id,'owned',now()
              FROM taska.payment_facts p JOIN taska.disputes d ON d.payment_id=p.id AND d.tenant_id=p.tenant_id
              JOIN taska.invoices i ON i.id=d.invoice_id AND i.tenant_id=d.tenant_id
              WHERE d.id='{dispute}' AND d.tenant_id='{tenant}';
          INSERT INTO taska.provider_payment_proofs(id,provider,provider_account_id,environment,provider_payment_id,
              tenant_id,invoice_id,operation_id,merchant_profile_version,amount_minor,currency,
              occurred_at,observed_at,evidence_digest)
            SELECT '{proof}',provider,provider_account_id,environment,provider_payment_id,tenant_id,invoice_id,
              operation_id,merchant_profile_version,2000,'EUR',now(),now(),repeat('b',64)
              FROM taska.provider_pay_routes WHERE tenant_id='{tenant}' AND invoice_id='{invoice}';
          INSERT INTO taska.provider_inbox(id,provider,provider_account_id,environment,event_id,payload_digest,
              observation,signature_verified,state,reason_code,assigned_tenant_id,evidence_id,received_at,next_attempt_at,processed_at)
            SELECT '{inbox}',provider,provider_account_id,'TEST','owned-event',repeat('a',64),
              jsonb_build_object('kind','DISPUTE','externalId','owned-dispute','outcome','WON',
                'paymentId',external_fact_id,'invoiceId','{invoice}','amount',amount_minor,'currency',currency),
              true,'APPLIED','DISPUTE_OBSERVED','{tenant}','{proof}',now(),now(),now()
              FROM taska.payment_facts WHERE tenant_id='{tenant}' AND id=(
                SELECT payment_id FROM taska.disputes WHERE id='{dispute}');
          INSERT INTO taska.dispute_observations(tenant_id,dispute_id,inbox_id,event_id,observed_outcome,occurred_at)
            VALUES('{tenant}','{dispute}','{inbox}','owned-event','WON',now());
          COMMIT;
        """)
        return dispute

    def coverage(self, tenant, invoice):
        return self.sql('billing_db', f"""
          SELECT p.status,p.starts_at,p.ends_at,s.autopay_state,
            (SELECT count(*) FROM taska.payment_facts WHERE tenant_id=p.tenant_id),
            (SELECT count(*) FROM taska.invoice_refund_requests WHERE tenant_id=p.tenant_id)
          FROM taska.subscription_periods p JOIN taska.subscriptions s ON s.tenant_id=p.tenant_id
          WHERE p.tenant_id='{tenant}' AND p.invoice_id='{invoice}';
        """).strip()

    def scenarios(self):
        report = super().scenarios()
        tenant, owner, ordinary, operator = self.profile_fixture
        invoice = RefundLocal.paid_invoice(self, tenant, 'PSP')
        dispute = self.observed(tenant, invoice)
        before = self.coverage(tenant, invoice)
        path = '/api/v1/tenants/' + tenant + '/billing/disputes?invoiceId=' + invoice
        ordinary.expect('GET', path, 403)
        items = self.uncached(owner.expect('GET', path, 200))['items']
        e.require(len(items) == 1 and items[0]['id'] == dispute and items[0]['affectsCurrentCoverage']
                  and items[0]['state'] == 'OPEN'
                  and items[0]['externalReference'] == 'owned-dispute'
                  and items[0]['evidenceReference'] == 'owned-event'
                  and items[0]['hasActivePaidCoverage'], 'Неполный ответ спора')
        admin = '/api/v1/admin/tenants/' + tenant + '/disputes/' + dispute + '/outcome'
        data = dict(outcome='WON', confirmed=True, externalReference=items[0]['externalReference'],
                    evidenceReference=items[0]['evidenceReference'])
        owner.expect('POST', admin, 403, data, self.headers('1'))
        operator.expect('POST', admin, 409, dict(data, evidenceReference='missing'), self.headers('1'))
        e.require(items == self.uncached(owner.expect('GET', path, 200))['items'], 'Unverified decision persisted')
        key = self.headers('1')
        won = self.uncached(operator.expect('POST', admin, 200, data, key))
        again = self.uncached(operator.expect('POST', admin, 200, data, key))
        e.require(won == again and won['finalOutcome'] == 'WON' and won['state'] == 'WON'
                  and not won['affectsCurrentCoverage'] and won['hasActivePaidCoverage']
                  and 'confirmedMoneyFactId' not in won, 'Outcome changed')
        e.require([won] == self.uncached(owner.expect('GET', path, 200))['items'], 'Owner cannot see outcome')
        e.require(before and before == self.coverage(tenant, invoice), 'Payment, period or autopay changed')
        return dict(report, disputeAccess='PASS', disputeEvidence='PASS', disputeReplayAndCoverage='PASS')


def dispute_store(root):
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-disputes-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='payment-disputes', local_cls=DisputeLocal, store_factory=dispute_store)
