package ru.taska.billing.retention;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.*;
import java.util.*;
import ru.taska.api.b2b.v1.RetentionStep;
import tools.jackson.databind.json.JsonMapper;

/** Signed, per-record source. The hash identifies an encrypted copy, never a business document. */
final class AccountingEvidence {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  static final Set<String> FINANCIAL =
      Set.of(
          "ledger",
          "invoices",
          "invoice_lines",
          "credit_notes",
          "payment_facts",
          "refund_facts",
          "chargeback_facts",
          "financial_approval_evidence");

  record Scope(UUID tenant, String dataset, UUID recordId, UUID caseId) {}

  record Source(Scope scope, long version, String hash, String evidence, byte[] signature) {
    byte[] message() {
      return String.join(
              "\n",
              "taska-billing-retention/ES_V1",
              scope.tenant.toString(),
              scope.dataset,
              scope.recordId.toString(),
              scope.caseId.toString(),
              Long.toString(version),
              hash,
              evidence)
          .getBytes(StandardCharsets.UTF_8);
    }
  }

  record Facts(
      UUID bookId,
      UUID fiscalPeriodId,
      Long closingRevision,
      String lastEntryAt,
      String precision,
      String fiscalZone,
      UUID sourceEvidenceRef,
      Boolean closed,
      Boolean extensionsVerified,
      Map<String, String> extensions,
      UUID claimCase,
      Boolean ossApplies,
      String operationAt,
      String settlementState,
      String terminalAt,
      String disposition) {}

  record Plan(RetentionStep step, Instant deadline) {}

  static Optional<Plan> verify(Source source, PublicKey authority) {
    try {
      var verifier = Signature.getInstance("Ed25519");
      verifier.initVerify(authority);
      verifier.update(source.message());
      if (!verifier.verify(source.signature)) return Optional.empty();
      return Optional.ofNullable(plan(source, JSON.readValue(source.evidence, Facts.class)));
    } catch (GeneralSecurityException | RuntimeException invalid) {
      return Optional.empty();
    }
  }

  private static Plan plan(Source source, Facts f) {
    var s = source.scope;
    if (!"ERASE_AUTHORIZED".equals(f.disposition)
        || source.version < 1
        || f.sourceEvidenceRef == null) return null;
    var step =
        RetentionStep.newBuilder()
            .setPhase(RetentionStep.Phase.SNAPSHOT)
            .setSubjectId(s.tenant.toString())
            .setDataset(s.dataset)
            .setRecordId(s.recordId.toString())
            .setCaseId(s.caseId.toString())
            .setSourceVersion(source.version)
            .setConfirmed(true)
            .setSourceEvidenceRef(f.sourceEvidenceRef.toString());
    if (s.dataset.equals("raw_provider_payload")) {
      if (!"TERMINAL".equals(f.settlementState) || f.terminalAt == null) return null;
      var terminal = Instant.parse(f.terminalAt);
      return new Plan(
          step.setStartEventAt(terminal.toString()).setAnchor("SETTLEMENT_TERMINAL_AT").build(),
          terminal.plus(Duration.ofDays(30)));
    }
    if (!Boolean.TRUE.equals(f.closed)
        || !Boolean.TRUE.equals(f.extensionsVerified)
        || f.extensions == null
        || f.ossApplies == null
        || f.bookId == null
        || f.fiscalPeriodId == null
        || f.closingRevision == null
        || f.closingRevision < 1) return null;
    var zone = ZoneId.of(f.fiscalZone);
    // Keep the original value and precision in evidence. A date expires at the exclusive next
    // midnight.
    Instant book =
        switch (f.precision) {
          case "INSTANT" -> Instant.parse(f.lastEntryAt);
          case "DATE" -> LocalDate.parse(f.lastEntryAt).plusDays(1).atStartOfDay(zone).toInstant();
          default -> throw new IllegalArgumentException();
        };
    var items = new TreeMap<String, Instant>();
    f.extensions.forEach((name, until) -> items.put(name, Instant.parse(until)));
    if (!Set.of("taxPrescriptionAt", "specialTaxRetentionUntil", "claimRetentionUntil")
        .containsAll(items.keySet())) return null;
    if (items.containsKey("claimRetentionUntil")) {
      if (f.claimCase == null) return null;
      step.setLegalCase(f.claimCase.toString());
    }
    var six = book.atOffset(ZoneOffset.UTC).plusYears(6).toInstant();
    var deadline = six;
    Instant yearBoundary = null;
    if (f.ossApplies) {
      int year = Instant.parse(f.operationAt).atZone(zone).getYear();
      yearBoundary = LocalDate.of(year + 1, 1, 1).atStartOfDay(zone).toInstant();
      Instant oss = LocalDate.of(year + 11, 1, 1).atStartOfDay(zone).toInstant();
      items.merge("specialTaxRetentionUntil", oss, AccountingEvidence::later);
    }
    step.setBookClosed(true)
        .setBookId(f.bookId.toString())
        .setFiscalPeriodId(f.fiscalPeriodId.toString())
        .setClosingRevision(f.closingRevision)
        .setExtensionsVerified(true)
        .setOssApplies(f.ossApplies);
    if (FINANCIAL.contains(s.dataset)) {
      step.setAnchor("BOOK_LAST_ENTRY_AT").setStartEventAt(book.toString());
    } else if (s.dataset.equals("oss_transaction_records") && f.ossApplies) {
      step.setAnchor("OPERATION_YEAR_END_AT").setStartEventAt(yearBoundary.toString());
      // The OSS rule accepts tax/claim fields only. Include every applicable floor in
      // taxPrescriptionAt.
      items.merge(
          "taxPrescriptionAt",
          later(six, items.remove("specialTaxRetentionUntil")),
          AccountingEvidence::later);
      deadline = yearBoundary.atOffset(ZoneOffset.UTC).plusYears(10).toInstant();
    } else return null;
    for (var item : items.entrySet()) {
      step.putExtensions(item.getKey(), item.getValue().toString());
      deadline = later(deadline, item.getValue());
    }
    return new Plan(step.build(), deadline);
  }

  private static Instant later(Instant a, Instant b) {
    return a.isAfter(b) ? a : b;
  }
}
