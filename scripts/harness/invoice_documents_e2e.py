"""TAS-482. Изолированная проверка выдачи PDF через доверенный RPC."""
from pathlib import Path
import hashlib
import subprocess
import tempfile
import uuid
import zipfile

import e2e as e
import trusted_rpc_e2e as t
from billing_profile_e2e import BillingProfileLocal


class InvoiceDocumentsLocal(BillingProfileLocal):
    def prepare_extra_databases(self):
        super().prepare_extra_databases()
        self.edge('api-gateway', 'billing-service', 'ru.taska.b2b.v1.BillingService/DownloadInvoiceDocument',
                  'downloadInvoiceDocument', ['WEB_TENANT', 'WEB_GLOBAL'], ['read'])
        self.refresh()

    def fixture(self, tenant, invoice):
        # Use the same generated protobuf as the actual billing jar.
        with tempfile.TemporaryDirectory() as work, zipfile.ZipFile(self.dir / 'jars/billing-service.jar') as jar:
            for name in jar.namelist():
                if name.startswith(('BOOT-INF/lib/grpc-common-lib-', 'BOOT-INF/lib/protobuf-java-')):
                    (Path(work) / Path(name).name).write_bytes(jar.read(name))
            return subprocess.check_output(['java', '-cp', work + '/*',
                                            str(Path(__file__).with_name('InvoiceSnapshot.java')),
                                            tenant, invoice], text=True, timeout=30)

    def scenarios(self):
        result = super().scenarios()
        tenant, owner, admin, scoped = self.profile_fixture
        invoice = str(uuid.uuid4())
        path = '/api/v1/tenants/' + tenant + '/billing/invoices/' + invoice + '/document'
        owner.expect('GET', path, 404)
        snapshot = self.fixture(tenant, invoice)
        self.sql('billing_db', """
            BEGIN;
            INSERT INTO taska.invoices(id,tenant_id,number,operation_id,target_key,purpose,plan_version_id,method,
                currency,currency_exponent,subtotal_minor,tax_minor,total_minor,issued_at,payable_until,
                terms_snapshot,pricing_snapshot,seller_snapshot,buyer_snapshot,snapshot)
            VALUES('{i}','{t}','TEST-PDF-1',gen_random_uuid(),'fixture','INITIAL',
                '00000000-0000-8000-8000-000000000001','PSP','EUR',2,2000,0,2000,
                '2026-01-03T00:00:00Z','2026-01-10T00:00:00Z','{{}}',
                '{{"commercialTerms":{{"configurationVersion":"1","environment":"COMMERCIAL_ENVIRONMENT_SANDBOX",
                    "seller":{{"profileVersion":"owned"}},"documentTemplateVersion":"doc-v1"}}}}',
                '{{}}','{{}}','{snapshot}');
            INSERT INTO taska.invoice_lines(tenant_id,invoice_id,line_no,description,quantity,net_minor,tax_minor,
                total_minor,taxes_snapshot,snapshot) VALUES('{t}','{i}',1,'Test only',1,2000,0,2000,'[]','');
            UPDATE taska.invoices SET state='OPEN' WHERE tenant_id='{t}' AND id='{i}';
            COMMIT;
            """.format(t=tenant, i=invoice, snapshot=snapshot))
        admin.expect('GET', path, 403)
        owner.expect('GET', path.replace(tenant, str(uuid.uuid4())), 403)
        first = owner.expect('GET', path, 200)
        e.require(first.body.startswith(b'%PDF-') and first.header('Content-Type') == 'application/pdf'
                  and 'no-store' in first.header('Cache-Control'), 'Unexpected document response')
        e.require(scoped.expect('GET', path, 200).body == first.body, 'Admin received another invoice')
        e.require(owner.expect('GET', path, 200).body == first.body, 'Invoice changed on replay')
        result['invoiceOwnerAndScopedAdmin'] = 'PASS'
        result['invoiceIsolationAndReplay'] = 'PASS'
        return result


def document_store(root):
    checkout = hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    directory = Path(tempfile.gettempdir()).resolve() / ('taska-pdf-' + checkout)
    return e.StateStore(root, artifact_directory=directory)


if __name__ == '__main__':
    t.main(description=__doc__, scenario='invoice-documents', local_cls=InvoiceDocumentsLocal, store_factory=document_store)
