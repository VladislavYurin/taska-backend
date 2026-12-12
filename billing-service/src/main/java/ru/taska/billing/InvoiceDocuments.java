package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.InvoiceStore.uuid;

import com.google.protobuf.ByteString;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.DownloadChunk;
import ru.taska.api.b2b.v1.DownloadInvoiceDocumentRpcRequest;
import ru.taska.api.b2b.v1.Invoice;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

/** Each invoice reserves an immutable, tenant-scoped object. Never serve a speculative render. */
final class InvoiceDocuments {
  private static final String ACTION = "downloadInvoiceDocument";
  private final TenantTransactionExecutor transactions;
  private final FinancialAccess access;
  private final Renderer renderer;

  interface Renderer {
    byte[] render(Invoice invoice, String commercialTerms) throws Exception;
  }

  InvoiceDocuments(
      TenantTransactionExecutor transactions, FinancialAccess access, Renderer renderer) {
    this.transactions = transactions;
    this.access = access;
    this.renderer = renderer;
  }

  Mono<byte[]> download(DownloadInvoiceDocumentRpcRequest request) {
    UUID tenant = uuid(request.getTenantId()), id = uuid(request.getInvoiceId());
    return access
        .authorize(tenant, ACTION, false)
        .flatMap(v -> transactions.execute(db -> load(db, tenant, id)))
        .flatMap(result -> access.authorize(tenant, ACTION, false).thenReturn(result))
        .onErrorMap(e -> !(e instanceof DomainException), e -> unavailable());
  }

  // Materialize at issuance even when the owner never calls download. Adapter errors leave
  // a durable PENDING object. A storage error rolls back the issuance transaction.
  Mono<Void> issue(DatabaseClient db, Invoice invoice, String terms) {
    return render(invoice, terms)
        .onErrorResume(e -> Mono.empty())
        .flatMap(pdf -> store(db, uuid(invoice.getTenantId()), uuid(invoice.getId()), pdf))
        .then();
  }

  private record ObjectRow(byte[] content, String snapshot, String terms) {}

  private Mono<byte[]> load(DatabaseClient db, UUID tenant, UUID id) {
    return db.sql(
            """
            SELECT i.snapshot, (i.pricing_snapshot->'commercialTerms')::text AS terms, d.content
            FROM taska.invoices i JOIN taska.invoice_documents d
                ON i.tenant_id=d.tenant_id AND i.id=d.invoice_id
            WHERE i.tenant_id=:t AND i.id=:i AND i.state<>'DRAFT'
            """)
        .bind("t", tenant)
        .bind("i", id)
        .map(
            (r, m) ->
                new ObjectRow(
                    r.get("content", byte[].class),
                    r.get("snapshot", String.class),
                    r.get("terms", String.class)))
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .flatMap(
            row -> {
              if (row.content() != null) return Mono.just(row.content());
              Invoice invoice = InvoiceStore.parsed(row.snapshot());
              if (!tenant.toString().equals(invoice.getTenantId())
                  || !id.toString().equals(invoice.getId())) return Mono.error(unavailable());
              return render(invoice, row.terms()).flatMap(pdf -> store(db, tenant, id, pdf));
            });
  }

  private Mono<byte[]> render(Invoice invoice, String terms) {
    return Mono.fromCallable(() -> renderer.render(invoice, terms))
        .subscribeOn(Schedulers.boundedElastic())
        .filter(p -> p.length >= 16 && p.length <= 2097152)
        .switchIfEmpty(Mono.error(unavailable()));
  }

  private Mono<byte[]> store(DatabaseClient db, UUID tenant, UUID id, byte[] pdf) {
    return db.sql(
            """
            UPDATE taska.invoice_documents SET content=:p
            WHERE tenant_id=:t AND invoice_id=:i AND content IS NULL RETURNING content
            """)
        .bind("p", pdf)
        .bind("t", tenant)
        .bind("i", id)
        .map((r, m) -> r.get("content", byte[].class))
        .one()
        .switchIfEmpty(
            Mono.defer(
                () ->
                    db.sql(
                            """
                            SELECT content FROM taska.invoice_documents WHERE tenant_id=:t AND invoice_id=:i AND state='READY'
                            """)
                        .bind("t", tenant)
                        .bind("i", id)
                        .map((r, m) -> r.get("content", byte[].class))
                        .one()))
        .switchIfEmpty(Mono.error(unavailable()));
  }

  private static DomainException unavailable() {
    return fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }

  static Flux<DownloadChunk> chunks(byte[] pdf) {
    int size = 64 * 1024;
    return Flux.range(0, (pdf.length + size - 1) / size)
        .map(
            i ->
                DownloadChunk.newBuilder()
                    .setContentType("application/pdf")
                    .setTotalBytes(pdf.length)
                    .setData(
                        ByteString.copyFrom(pdf, i * size, Math.min(size, pdf.length - i * size)))
                    .build());
  }
}
