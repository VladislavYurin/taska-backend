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
        invalid = operator.expect('POST', path, 400, dict(body, amount=100), key)
        e.require(invalid.header('Content-Type').startswith('application/problem+json')
                  and invalid.json().get('code') and 'violations' in invalid.json(),
                  'Отказ возврата потерял контракт Problem')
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
        for reason in ('LATE_INITIAL', 'CLOSED_CREATION', 'EXPIRED_PARTIAL'):
            self.late_return(tenant, owner, ordinary, operator, first, reason)
        return dict(report, wireExcessBound='PASS', wireExcessConfirmed='PASS',
                    paidCoveragePreserved='PASS', lateWireReturns='PASS')

    def late_return(self, tenant, owner, ordinary, operator, source, reason):
        invoice, payment, case, refund = [str(uuid.uuid4()) for _ in range(4)]
        # Фикстура сохраняет уже принятое решение сверки без аллокации и команды REQUEST_RETURN.
        self.sql('billing_db', f"""
            BEGIN;
            INSERT INTO taska.invoices
              SELECT (jsonb_populate_record(NULL::taska.invoices, to_jsonb(i) ||
                jsonb_build_object('id','{invoice}','number','OWNED-{invoice}',
                  'operation_id','{invoice}','target_key','{invoice}','state','DRAFT','version',1))).*
              FROM taska.invoices i WHERE tenant_id='{tenant}' AND id='{source['invoiceId']}';
            INSERT INTO taska.invoice_lines
              SELECT (jsonb_populate_record(NULL::taska.invoice_lines, to_jsonb(l) ||
                jsonb_build_object('invoice_id','{invoice}'))).*
              FROM taska.invoice_lines l WHERE tenant_id='{tenant}' AND invoice_id='{source['invoiceId']}';
            UPDATE taska.invoices SET state='OPEN' WHERE tenant_id='{tenant}' AND id='{invoice}';
            INSERT INTO taska.payment_facts
              SELECT (jsonb_populate_record(NULL::taska.payment_facts, to_jsonb(p) ||
                jsonb_build_object('id','{payment}','root_payment_id','{payment}',
                  'external_fact_id','{payment}','amount_minor',500))).*
              FROM taska.payment_facts p WHERE tenant_id='{tenant}' AND id='{source['paymentId']}';
            INSERT INTO taska.settlement_cases
              (id,tenant_id,payment_fact_id,source_fact_id,invoice_id,kind,state,assigned_to)
              SELECT '{case}','{tenant}','{payment}','{payment}','{invoice}','LATE',
                'RETURN_IN_PROGRESS',c.assigned_to
              FROM taska.settlement_cases c JOIN taska.refunds r ON r.tenant_id=c.tenant_id AND r.case_id=c.id
              WHERE r.tenant_id='{tenant}' AND r.id='{source['id']}';
            INSERT INTO taska.refunds
              SELECT (jsonb_populate_record(NULL::taska.refunds, to_jsonb(r) ||
                jsonb_build_object('id','{refund}','case_id','{case}','payment_fact_id','{payment}',
                  'principal_minor',500,'offset_minor',0,'state','REQUESTED','decision_at',NULL,
                  'submitted_at',NULL,'confirmed_at',NULL,'submission_reference_hash',NULL,
                  'confirmed_fact_id',NULL))).*
              FROM taska.refunds r WHERE tenant_id='{tenant}' AND id='{source['id']}';
            INSERT INTO taska.wire_return_decisions
              (tenant_id,payment_id,invoice_id,refund_id,reason,actor_id,decided_at)
              SELECT '{tenant}','{payment}','{invoice}','{refund}','{reason}',assigned_to,now()
              FROM taska.settlement_cases WHERE tenant_id='{tenant}' AND id='{case}';
            COMMIT;
        """)
        path = '/api/v1/tenants/' + tenant + '/billing/refunds'
        ordinary.expect('GET', path + '/' + refund, 403)
        first = self.uncached(owner.expect('GET', path + '/' + refund, 200))
        page = self.uncached(owner.expect('GET', path + '?invoiceId=' + invoice, 200))
        e.require(page['items'] == [first] and first['id'] == refund
                  and first['amount']['amountMinor'] == '500', 'Поздний возврат скрыт из списка')
        admin = '/api/v1/admin/tenants/' + tenant + '/refunds/' + refund
        decision = {'decision': 'APPROVE', 'reason': 'Verified fixture', 'confirmed': True}
        operator.expect('POST', admin + '/decision', 412, decision, self.headers('999'))
        approved = self.uncached(operator.expect('POST', admin + '/decision', 200,
                                                 decision, self.headers(first['version'])))
        proof = {'externalReference': 'owned-bank-' + refund, 'confirmed': True,
                 'evidenceReference': 'owned-proof'}
        sent = self.uncached(operator.expect('POST', admin + '/submit', 200,
                                             proof, self.headers(approved['version'])))
        confirmation = dict(proof, confirmedAt=datetime.datetime.now(datetime.timezone.utc).isoformat())
        key = self.headers(sent['version'])
        done = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, key))
        repeated = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, key))
        e.require(done == repeated and done['state'] == 'CONFIRMED'
                  and done['sendDueAt'] == first['sendDueAt'], 'Повтор изменил поздний возврат')
        state = self.sql('billing_db', f"""
            SELECT b.net_allocated,b.unallocated_remaining,b.confirmed_net_returned,
              (SELECT count(*) FROM taska.payment_facts f WHERE f.tenant_id=b.tenant_id AND f.parent_fact_id=b.id)
            FROM taska.financial_balances b WHERE b.tenant_id='{tenant}' AND b.id='{payment}';
        """).strip()
        e.require(state == '0|0|500|1', 'Поздний возврат изменил аллокацию или повторно списал деньги')


if __name__ == '__main__':
    t.main(description=__doc__, scenario='wire-excess', local_cls=ExcessLocal, store_factory=wire_store)
