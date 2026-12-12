package ru.taska.controller;

import static ru.taska.controller.TenantRestInput.*;

import com.google.protobuf.Message;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.service.TenantManagementClient;
import ru.taska.service.TenantRestViews;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/api/v1/admin/billing")
public final class WireReceiptController {
  private final GatewayRequestExecutor executor;
  private final TenantManagementClient client;

  public WireReceiptController(GatewayRequestExecutor executor, TenantManagementClient client) {
    this.executor = executor;
    this.client = client;
  }

  private Mono<ResponseEntity<Object>> response(
      ServerWebExchange e, int status, Function<GatewayContext, Mono<? extends Message>> call) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(e, EndpointSecurity.PROTECTED, c -> call.apply(c).map(TenantRestViews::rest))
        .map(body -> ResponseEntity.status(status).body(body));
  }

  @PostMapping("/unallocated-returns")
  public Mono<ResponseEntity<Object>> returnUnallocatedReceipt(ServerWebExchange e) {
    return response(
        e,
        201,
        c -> {
          var key = mutation(e, false);
          return body(e, Set.of("paymentFactId", "reasonCode"), Set.of("confirmed"))
              .flatMap(
                  b -> {
                    if (!"EXCESS".equals(text(b, "reasonCode", 30))) throw invalid("reasonCode");
                    var request =
                        UnallocatedReturnRequest.newBuilder()
                            .setPaymentFactId(
                                uuid(text(b, "paymentFactId", 36), "paymentFactId").toString())
                            .setReasonCode(RefundReasonCode.REFUND_REASON_CODE_EXCESS)
                            .setConfirmed(b.has("confirmed") && confirmed(b))
                            .build();
                    return client.returnUnallocatedReceipt(request, key, c);
                  });
        });
  }

  @GetMapping("/wire-receipts")
  public Mono<ResponseEntity<Object>> list(
      @RequestParam(required = false) String cursor,
      @RequestParam(required = false, defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(e, 200, c -> client.listWireReceipts(page(cursor, limit), c));
  }

  @GetMapping("/unmatched-wire-receipts")
  public Mono<ResponseEntity<Object>> unmatched(
      @RequestParam(required = false) String cursor,
      @RequestParam(required = false, defaultValue = "50") int limit,
      ServerWebExchange e) {
    return response(e, 200, c -> client.listUnmatchedWireReceipts(page(cursor, limit), c));
  }

  @PostMapping("/unmatched-wire-receipts")
  public Mono<ResponseEntity<Object>> unknown(ServerWebExchange e) {
    return response(
        e,
        201,
        c -> {
          var key = mutation(e, false);
          return body(
                  e,
                  Set.of(
                      "bankReference",
                      "amount",
                      "evidenceReference",
                      "evidenceDigest",
                      "occurredPrecision",
                      "providerAccountId"),
                  Set.of("payerRef", "occurredAt", "occurredNotBefore", "occurredBefore"))
              .flatMap(
                  b -> {
                    var source = receipt(b);
                    var q =
                        RecordUnmatchedWireReceiptRequest.newBuilder()
                            .setBankReference(source.getBankReference())
                            .setAmount(source.getAmount())
                            .setProviderAccountId(source.getProviderAccountId())
                            .setEvidenceReference(source.getEvidenceReference())
                            .setEvidenceDigest(digest(b))
                            .setOccurredPrecision(source.getOccurredPrecision());
                    if (b.has("payerRef")) q.setPayerRef(source.getPayerRef());
                    if (source.hasOccurredAt()) q.setOccurredAt(source.getOccurredAt());
                    else
                      q.setOccurredBefore(source.getOccurredBefore())
                          .setOccurredNotBefore(source.getOccurredNotBefore());
                    return client.recordUnmatchedWireReceipt(q.build(), key, c);
                  });
        });
  }

  private static String digest(JsonNode b) {
    String value = text(b, "evidenceDigest", 64);
    if (!value.matches("[a-f0-9]{64}")) throw invalid("evidenceDigest");
    return value;
  }

  @PostMapping("/unmatched-wire-receipts/{receiptId}/assignment")
  public Mono<ResponseEntity<Object>> assign(@PathVariable UUID receiptId, ServerWebExchange e) {
    return response(
        e,
        201,
        c -> {
          var key = mutation(e, false);
          return body(
                  e,
                  Set.of(
                      "invoiceId", "payerRef", "evidenceReference", "evidenceDigest", "confirmed"))
              .flatMap(
                  b -> {
                    if (!confirmed(b)) throw invalid("confirmed");
                    var q =
                        AssignUnmatchedWireReceiptRequest.newBuilder()
                            .setInvoiceId(uuid(text(b, "invoiceId", 36), "invoiceId").toString())
                            .setPayerRef(text(b, "payerRef", 200))
                            .setEvidenceReference(text(b, "evidenceReference", 200))
                            .setEvidenceDigest(digest(b))
                            .setConfirmed(true);
                    return client.assignUnmatchedWireReceipt(receiptId, q.build(), key, c);
                  });
        });
  }

  @PostMapping("/wire-receipts")
  public Mono<ResponseEntity<Object>> record(ServerWebExchange e) {
    return response(
        e,
        201,
        c -> {
          var key = mutation(e, false);
          return body(
                  e,
                  Set.of(
                      "bankReference",
                      "amount",
                      "evidenceReference",
                      "occurredPrecision",
                      "payerRef",
                      "providerAccountId"),
                  Set.of("invoiceId", "occurredAt", "occurredNotBefore", "occurredBefore"))
              .flatMap(b -> client.recordWireReceipt(receipt(b), key, c));
        });
  }

  static RecordWireReceiptRequest receipt(JsonNode b) {
    var a = b.get("amount");
    if (a == null
        || !a.isObject()
        || !a.propertyNames().equals(Set.of("amountMinor", "currency", "exponent"))
        || !"EUR".equals(text(a, "currency", 3))
        || !a.get("exponent").isIntegralNumber()
        || !"2".equals(a.get("exponent").toString())) throw invalid("amount");
    String minor = text(a, "amountMinor", 19);
    if (!minor.matches("[1-9][0-9]{0,18}")) throw invalid("amountMinor");
    var q =
        RecordWireReceiptRequest.newBuilder()
            .setBankReference(text(b, "bankReference", 200))
            .setAmount(
                Money.newBuilder()
                    .setAmountMinor(minor)
                    .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
                    .setExponent(2))
            .setEvidenceReference(text(b, "evidenceReference", 300))
            .setPayerRef(b.has("payerRef") ? text(b, "payerRef", 200) : "")
            .setProviderAccountId(text(b, "providerAccountId", 200));
    if (b.has("invoiceId")) q.setInvoiceId(uuid(text(b, "invoiceId", 36), "invoiceId").toString());
    switch (text(b, "occurredPrecision", 8)) {
      case "EXACT" -> {
        if (b.has("occurredNotBefore") || b.has("occurredBefore"))
          throw invalid("occurredPrecision");
        q.setOccurredPrecision(OccurrencePrecision.OCCURRENCE_PRECISION_EXACT)
            .setOccurredAt(text(b, "occurredAt", 64));
      }
      case "DAY" -> {
        if (b.has("occurredAt") && !b.get("occurredAt").isNull()) throw invalid("occurredAt");
        q.setOccurredPrecision(OccurrencePrecision.OCCURRENCE_PRECISION_DAY)
            .setOccurredBefore(text(b, "occurredBefore", 64))
            .setOccurredNotBefore(text(b, "occurredNotBefore", 64));
      }
      default -> throw invalid("occurredPrecision");
    }
    return q.build();
  }

  @PostMapping("/wire-receipts/{paymentId}/confirm")
  public Mono<ResponseEntity<Object>> confirm(@PathVariable UUID paymentId, ServerWebExchange e) {
    return response(
        e,
        200,
        c -> {
          var key = mutation(e, false);
          return body(
                  e,
                  Set.of("confirmed", "evidenceReference"),
                  Set.of("expectedInvoiceId", "evidenceId"))
              .flatMap(
                  b -> {
                    if (!confirmed(b)) throw invalid("confirmed");
                    var q =
                        ConfirmWireReceiptRequest.newBuilder()
                            .setConfirmed(true)
                            .setEvidenceReference(text(b, "evidenceReference", 300));
                    if (b.has("expectedInvoiceId"))
                      q.setExpectedInvoiceId(
                          uuid(text(b, "expectedInvoiceId", 36), "expectedInvoiceId").toString());
                    if (b.has("evidenceId"))
                      q.setEvidenceId(uuid(text(b, "evidenceId", 36), "evidenceId").toString());
                    return client.confirmWireReceipt(paymentId, q.build(), key, c);
                  });
        });
  }

  @PostMapping("/wire-receipts/{paymentId}/evidence-refinements")
  public Mono<ResponseEntity<Object>> refine(@PathVariable UUID paymentId, ServerWebExchange e) {
    return response(
        e,
        201,
        c -> {
          var key = mutation(e, false);
          return body(
                  e,
                  Set.of(
                      "confirmed",
                      "evidenceRef",
                      "digest",
                      "payerRef",
                      "occurredPrecision",
                      "occurredAt"))
              .flatMap(
                  b -> {
                    if (!confirmed(b) || !"EXACT".equals(text(b, "occurredPrecision", 8)))
                      throw invalid("confirmed");
                    var q =
                        FinancialEvidenceRefinementRequest.newBuilder()
                            .setConfirmed(true)
                            .setOccurredPrecision(OccurrencePrecision.OCCURRENCE_PRECISION_EXACT)
                            .setOccurredAt(text(b, "occurredAt", 64))
                            .setEvidenceRef(text(b, "evidenceRef", 300))
                            .setDigest(text(b, "digest", 64))
                            .setPayerRef(text(b, "payerRef", 200));
                    return client.appendWireEvidenceRefinement(paymentId, q.build(), key, c);
                  });
        });
  }
}
