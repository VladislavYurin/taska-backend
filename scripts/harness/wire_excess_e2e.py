"""TAS-486. Возврат тестовой переплаты на изолированной базе с проверкой срока и покрытия."""
import datetime
import hashlib
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal
from subscription_refunds_e2e import RefundLocal
from wire_receipts_e2e import wire_store


class ExcessLocal(RefundLocal):
    def configure_service(self, name, env, props):
        super().configure_service(name, env, props)
        if name == 'billing-service':
            env['BILLING_WIRE_ACCOUNT_REFERENCE'] = 'owned'
            env['BILLING_WIRE_ENVIRONMENT'] = 'SANDBOX'
            calendar = 'WIRE_RETURN_ES_V1|SANDBOX|WIRE_RETURN_ES_V1|test-v1|2026-01-01|2032-12-31|2027-01-01'
            env['BILLING_WIRE_RETURN_CALENDAR'] = calendar
            env['BILLING_WIRE_RETURN_CALENDAR_SHA256'] = hashlib.sha256(calendar.encode()).hexdigest()

    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'api-gateway', 'gatewayRequest', 'gatewayRequest',
                  ['WEB_GLOBAL'], ['tenants:select', 'tenants:create', 'account:read', 'account:write'], mode='NONE')
        service = 'ru.taska.b2b.v1.WireReceiptService/ReturnUnallocatedReceipt'
        for mode, scopes in (('NONE', ['tenants:select']), ('BOUND', ['read', 'write'])):
            self.edge('api-gateway', 'billing-service', service, 'returnUnallocatedReceipt',
                      ['WEB_GLOBAL'], scopes, mode=mode)
        self.refresh()

    def scenarios(self):
        report = BillingProfileLocal.scenarios(self)
        tenant, owner, ordinary, operator = self.profile_fixture
        invoice = self.wire_invoice(tenant, received=2500)
        payment = self.sql('billing_db', f"""
            BEGIN;
            INSERT INTO taska.wire_receipt_entries(id,bank_reference,account_ref,environment,amount_minor,payer_ref,
              invoice_id,occurred_precision,occurred_at,evidence_ref,evidence_hash,actor_id,observed_at)
              SELECT id,external_fact_id,provider_account_id,environment,amount_minor,payer_ref,
                '{invoice}',occurred_precision,occurred_at,evidence_ref,evidence_digest,verified_by,observed_at
              FROM taska.payment_facts WHERE tenant_id='{tenant}' AND fact_kind='PAYMENT';
            INSERT INTO taska.wire_balances SELECT id,500,0 FROM taska.wire_receipt_entries;
            INSERT INTO taska.wire_confirmations(payment_id,invoice_id,evidence_ref,occurred_at,confirmed_by,confirmed_at)
              SELECT id,invoice_id,evidence_ref,occurred_at,actor_id,observed_at FROM taska.wire_receipt_entries;
            INSERT INTO taska.wire_assessments SELECT financial_fact_id,id,2000 FROM taska.payment_settlements
              WHERE tenant_id='{tenant}' AND invoice_id='{invoice}';
            INSERT INTO taska.settlement_cases(tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state)
              SELECT '{tenant}',id,id,invoice_id,'OVERPAYMENT','RETURN_REQUIRED' FROM taska.wire_receipt_entries;
            COMMIT;
            SELECT id FROM taska.wire_receipt_entries;
        """).strip()
        path = '/api/v1/admin/billing/unallocated-returns'
        body = {'paymentFactId': payment, 'reasonCode': 'EXCESS', 'confirmed': True}
        key = {'Idempotency-Key': str(uuid.uuid4())}
        ordinary.expect('POST', path, 403, body, key)
        operator.expect('POST', path, 400, dict(body, amount=100), key)
        first = self.uncached(operator.expect('POST', path, 201, body, key))
        e.require(first['kind'] == 'UNALLOCATED_RETURN' and first['amount']['amountMinor'] == '500',
                  'Invalid reserved principal')
        admin = '/api/v1/admin/tenants/' + tenant + '/refunds/' + first['id']
        decision = {'decision': 'APPROVE', 'reason': 'Verified fixture', 'confirmed': True}
        approved = self.uncached(operator.expect('POST', admin + '/decision', 200, decision, self.headers(first['version'])))
        proof = {'externalReference': 'owned-bank-' + invoice, 'confirmed': True, 'evidenceReference': 'bank-proof'}
        sent = self.uncached(operator.expect('POST', admin + '/submit', 200, proof, self.headers(approved['version'])))
        e.require(sent['state'] == 'SUBMITTING' and sent['sendDueAt'] == first['sendDueAt'], 'SLA changed')
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        confirmation = dict(proof, confirmedAt=now)
        confirm_key = self.headers(sent['version'])
        done = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, confirm_key))
        replay = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, confirm_key))
        e.require(done == replay and done['state'] == 'CONFIRMED', 'Confirmed excess not immutable')
        e.require(self.uncached(operator.expect('POST', path, 201, body, key)) == first, 'Reservation replay changed')
        page = self.uncached(owner.expect('GET', '/api/v1/tenants/' + tenant + '/billing/refunds', 200))
        e.require(page['items'] == [done], 'Excess missing from history')
        state = self.sql('billing_db', f"""
          SELECT p.status,b.net_allocated,b.unallocated_remaining,b.confirmed_net_returned
          FROM taska.subscription_periods p JOIN taska.financial_balances b
            ON b.id=p.source_financial_fact_id AND b.tenant_id=p.tenant_id WHERE p.tenant_id='{tenant}';
        """).strip()
        e.require(state == 'GRANTED|2000|0|500', 'Independent coverage or balance changed')
        return dict(report, wireExcessBound='PASS', wireExcessConfirmed='PASS', paidCoveragePreserved='PASS')


if __name__ == '__main__':
    t.main(description=__doc__, scenario='wire-excess', local_cls=ExcessLocal, store_factory=wire_store)
