"""TAS-358. Изолированная заявка, решение и подтверждение синтетического возврата WIRE."""
import datetime
import hashlib
import uuid

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal


class RefundLocal(BillingProfileLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        for verb in ('ListRefunds', 'GetRefund', 'RequestFullSubscriptionRefund',
                     'DecideRefund', 'SubmitRefund', 'ConfirmRefund'):
            scopes = ['read'] if verb.startswith(('List', 'Get')) else ['read', 'write']
            self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/' + verb,
                      verb[0].lower() + verb[1:], ['WEB_TENANT', 'WEB_GLOBAL'], scopes)
        self.refresh()

    def sandbox_market(self, owner):
        super().sandbox_market(owner)
        digest = hashlib.sha256(b'WIRE_RETURN_ES_V1\n2026-01-01\n2032-12-31\n').hexdigest()
        self.sql('tenant_db', """
            INSERT INTO taska.platform_configuration_versions(key,version,value_type,value,effective_at,changed_by,created_at)
            SELECT key,3,value_type,jsonb_set(value,'{bank,calendarDigest}',to_jsonb('%s'::text)),
                   clock_timestamp(),changed_by,clock_timestamp()
            FROM taska.platform_configuration_versions WHERE key='MERCHANT_CONFIGURATION' AND version=2;
            """ % digest)
        self.sql('billing_db', """
            INSERT INTO taska.wire_refund_calendars VALUES('owned','SANDBOX','%s','2026-01-01','2032-12-31','{}');
            """ % digest)

    def wire_invoice(self, tenant, received=2000):
        return self.paid_invoice(tenant, 'WIRE', received)

    def paid_invoice(self, tenant, method, received=2000):
        e.require(method in ('WIRE', 'PSP'), 'Unsupported fixture method')
        provider = 'BANK' if method == 'WIRE' else 'TEST_PSP'
        invoice, period, operation, fact, match = [str(uuid.uuid4()) for _ in range(5)]
        plan = str(uuid.UUID(self.sql('billing_db', "SELECT id FROM taska.catalog_plan_versions"
                                      " WHERE plan_code='PAID' AND version=1;").strip()))
        self.sql('billing_db', f"""
          BEGIN;
          UPDATE taska.subscriptions SET selected_plan_version_id=p.id,selected_terms_snapshot=to_jsonb(p),
            mode='PAID' FROM taska.catalog_plan_versions p WHERE p.id='{plan}' AND tenant_id='{tenant}';
          INSERT INTO taska.invoices(id,tenant_id,number,operation_id,target_key,purpose,plan_version_id,method,
            currency,currency_exponent,subtotal_minor,tax_minor,total_minor,issued_at,payable_until,
            terms_snapshot,pricing_snapshot,seller_snapshot,buyer_snapshot,snapshot)
          VALUES('{invoice}','{tenant}','OWNED-{invoice}','{operation}','{invoice}','INITIAL','{plan}',
            '{method}','EUR',2,2000,0,2000,now(),now()+interval '7 days','{{}}','{{}}','{{}}','{{}}','');
          INSERT INTO taska.invoice_lines(tenant_id,invoice_id,line_no,description,quantity,net_minor,tax_minor,total_minor,taxes_snapshot,snapshot)
            VALUES('{tenant}','{invoice}',1,'Synthetic paid invoice',1,2000,0,2000,'[]','');
          UPDATE taska.invoices SET state='OPEN' WHERE id='{invoice}';
          INSERT INTO taska.payment_facts(id,tenant_id,provider,provider_account_id,environment,external_fact_id,
            fact_kind,root_payment_id,amount_minor,currency,currency_exponent,source_method,occurred_precision,occurred_at,
            observed_at,verified_at,verified_by,payer_ref,evidence_ref,evidence_digest,request_hash)
          VALUES('{fact}','{tenant}','{provider}','owned','SANDBOX','{fact}','PAYMENT','{fact}',{received},'EUR',2,'{method}',
            'EXACT',now(),now(),now(),gen_random_uuid(),'payer','proof',repeat('a',32)::bytea,repeat('b',32)::bytea);
          INSERT INTO taska.invoice_payment_matches(id,tenant_id,payment_fact_id,invoice_id,amount_minor,operation_id)
            VALUES('{match}','{tenant}','{fact}','{invoice}',2000,gen_random_uuid());
          INSERT INTO taska.payment_allocations(id,tenant_id,payment_fact_id,invoice_id,match_id,amount_minor,operation_id,eligibility_evidence)
            VALUES(gen_random_uuid(),'{tenant}','{fact}','{invoice}','{match}',2000,gen_random_uuid(),'{{}}');
          INSERT INTO taska.subscription_periods(id,tenant_id,invoice_id,source_financial_fact_id,plan_version_id,
            starts_at,ends_at,anchor_day,anchor_time_utc,activation_operation_id,terms_snapshot,confirmed_at,payment_source)
          SELECT '{period}','{tenant}','{invoice}','{fact}',id,now(),now()+interval '1 day',
            19,'12:00','{operation}',to_jsonb(p),now(),'{method}' FROM taska.catalog_plan_versions p WHERE id='{plan}';
          UPDATE taska.subscriptions SET current_period_id='{period}' WHERE tenant_id='{tenant}';
          INSERT INTO taska.payment_settlements(id,tenant_id,invoice_id,financial_fact_id,coverage_id,occurred_at,
            invoice_deadline,plan_version_id,outcome,reason_code,response)
          SELECT gen_random_uuid(),tenant_id,id,'{fact}','{period}',issued_at,payable_until,plan_version_id,
            'APPLIED','{method}','fixture' FROM taska.invoices WHERE tenant_id='{tenant}' AND id='{invoice}';
          UPDATE taska.invoices SET state='PAID' WHERE id='{invoice}';
          COMMIT;
        """)
        return invoice

    def scenarios(self):
        report = super().scenarios()
        tenant, owner, ordinary, operator = self.profile_fixture
        invoice = self.wire_invoice(tenant)
        path = '/api/v1/tenants/' + tenant + '/billing/refunds'
        request = {'invoiceId': invoice, 'reasonCode': 'BILLING_ERROR', 'reason': 'Owned request', 'confirmed': True}
        key = {'Idempotency-Key': str(uuid.uuid4())}
        ordinary.expect('GET', path, 403)
        ordinary.expect('POST', path, 403, request, key)
        first = self.uncached(owner.expect('POST', path, 201, request, key))
        e.require(first['state'] == 'REQUESTED' and first['amount']['amountMinor'] == '2000'
                  and first['awaitingEvidence'] and 'sendDueAt' not in first, 'Invalid initial refund')
        detail = path + '/' + first['id']
        admin = '/api/v1/admin/tenants/' + tenant + '/refunds/' + first['id']
        decision = {'decision': 'APPROVE', 'reason': 'Verified fixture', 'confirmed': True,
                    'evidenceReference': 'billing-proof'}
        owner.expect('POST', admin + '/decision', 403, decision, self.headers('1'))
        approved = self.uncached(operator.expect('POST', admin + '/decision', 200, decision, self.headers('1')))
        e.require(approved['state'] == 'APPROVED' and approved['sendDueAt'] == approved['decisionDueAt']
                  and approved['slaSnapshot']['timezone'] == 'Europe/Madrid', 'Deadline missing')
        proof = {'externalReference': 'owned-bank-' + invoice, 'confirmed': True, 'evidenceReference': 'bank-proof'}
        sent = self.uncached(operator.expect('POST', admin + '/submit', 200, proof, self.headers('2')))
        e.require(sent['state'] == 'SUBMITTING' and sent['sendDueAt'] == approved['sendDueAt'], 'SLA changed')
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        confirmation = dict(proof, confirmedAt=now)
        confirm_key = self.headers('3')
        confirmed = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, confirm_key))
        replay = self.uncached(operator.expect('POST', admin + '/confirm', 200, confirmation, confirm_key))
        e.require(replay == confirmed and confirmed['state'] == 'CONFIRMED', 'Duplicate refund confirmation')
        e.require(self.uncached(owner.expect('POST', path, 201, request, key)) == first, 'Request receipt changed')
        e.require(self.uncached(owner.expect('GET', detail, 200)) == confirmed, 'Owner cannot see refund')
        page = self.uncached(operator.expect('GET', path + '?invoiceId=' + invoice, 200))
        e.require(page['items'] == [confirmed] and 'externalReference' not in confirmed, 'Unsafe refund list')
        count = self.sql('billing_db', "SELECT count(*) FROM taska.payment_facts WHERE tenant_id='%s'"
                         " AND fact_kind='REFUND';" % tenant).strip()
        e.require(count == '1', 'Refund was not booked exactly once')
        return dict(report, refundBoundary='PASS', refundWireDeadline='PASS', refundConfirmationReplay='PASS')


if __name__ == '__main__':
    t.main(description=__doc__, scenario='subscription-refunds', local_cls=RefundLocal)
