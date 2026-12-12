package ru.taska.billing.retention;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.billing.retention.AccountingEvidence.*;

import java.security.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import ru.taska.capability.ManagedDomainReads;
import tools.jackson.databind.json.JsonMapper;

class AccountingEvidenceTest {
  static final byte[] COPY =
      "synthetic-ciphertext".getBytes(java.nio.charset.StandardCharsets.UTF_8);
  static final KeyPair SIGNER = key();

  static KeyPair key() {
    try {
      return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  static Scope scope(String dataset) {
    return new Scope(UUID.randomUUID(), dataset, UUID.randomUUID(), UUID.randomUUID());
  }

  static Map<String, Object> facts() {
    var f = new TreeMap<String, Object>();
    f.put("bookId", UUID.randomUUID().toString());
    f.put("fiscalPeriodId", UUID.randomUUID().toString());
    f.put("closingRevision", 1);
    f.put("lastEntryAt", "2016-02-29T12:15:05.123456Z");
    f.put("precision", "INSTANT");
    f.put("fiscalZone", "Europe/Madrid");
    f.put("sourceEvidenceRef", UUID.randomUUID().toString());
    f.put("closed", true);
    f.put("extensionsVerified", true);
    f.put("extensions", Map.of());
    f.put("ossApplies", false);
    f.put("disposition", "ERASE_AUTHORIZED");
    return f;
  }

  static Source sign(Scope scope, long version, Map<String, Object> facts) {
    try {
      String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(COPY));
      var evidence = JsonMapper.builder().build().writeValueAsString(facts);
      var source = new Source(scope, version, hash, evidence, null);
      Signature signer = Signature.getInstance("Ed25519");
      signer.initSign(SIGNER.getPrivate());
      signer.update(source.message());
      return new Source(scope, version, hash, evidence, signer.sign());
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  static Plan evaluate(String dataset, Map<String, Object> facts) {
    return verify(sign(scope(dataset), 1, facts), SIGNER.getPublic()).orElseThrow();
  }

  @Test
  void leapDayAppliesAcrossAllFinancialDatasets() {
    for (var dataset : FINANCIAL) {
      var plan = evaluate(dataset, facts());
      assertEquals(Instant.parse("2022-02-28T12:15:05.123456Z"), plan.deadline());
      assertEquals("BOOK_LAST_ENTRY_AT", plan.step().getAnchor());
    }
  }

  @Test
  void sourceDateUsesFiscalZoneAndExtensionRequiresSpecificClaim() {
    var f = facts();
    f.put("lastEntryAt", "2016-03-27");
    f.put("precision", "DATE");
    assertEquals("2016-03-27T22:00:00Z", evaluate("ledger", f).step().getStartEventAt());
    f.put(
        "extensions",
        Map.of(
            "claimRetentionUntil",
            "2031-02-03T00:00:00Z",
            "taxPrescriptionAt",
            "2030-01-01T00:00:00Z"));
    assertTrue(verify(sign(scope("invoices"), 1, f), SIGNER.getPublic()).isEmpty());
    f.put("claimCase", UUID.randomUUID().toString());
    assertEquals("2031-02-03T00:00:00Z", evaluate("ledger", f).deadline().toString());
  }

  @Test
  void lateCorrectionOnlyAffectsSignedRecord() {
    var a = scope("invoices");
    var b = scope("invoices");
    var f = facts();
    var independent = sign(b, 1, f);
    f.put("closingRevision", 2);
    f.put("lastEntryAt", "2018-01-01T00:00:00Z");
    var corrected = sign(a, 2, f);
    assertEquals(
        "2024-01-01T00:00:00Z",
        verify(corrected, SIGNER.getPublic()).orElseThrow().deadline().toString());
    assertEquals(
        "2022-02-28T12:15:05.123456Z",
        verify(independent, SIGNER.getPublic()).orElseThrow().deadline().toString());
    assertTrue(
        verify(
                new Source(b, 2, corrected.hash(), corrected.evidence(), corrected.signature()),
                SIGNER.getPublic())
            .isEmpty());
    assertTrue(verify(corrected, key().getPublic()).isEmpty());
  }

  @Test
  void ossOnlyWhenApplicableAndUsesLocalYear() {
    var f = facts();
    f.put("operationAt", "2015-12-31T23:30:00Z");
    assertTrue(verify(sign(scope("oss_transaction_records"), 1, f), SIGNER.getPublic()).isEmpty());
    f.put("ossApplies", true);
    for (var dataset : List.of("oss_transaction_records", "invoices"))
      assertEquals("2026-12-31T23:00:00Z", evaluate(dataset, f).deadline().toString());
  }

  @Test
  void unverifiedOrBlockedIsHeld() {
    for (var missing :
        List.of(
            "bookId",
            "closed",
            "extensionsVerified",
            "extensions",
            "sourceEvidenceRef",
            "fiscalPeriodId",
            "closingRevision",
            "ossApplies",
            "lastEntryAt",
            "precision")) {
      var f = facts();
      f.remove(missing);
      assertTrue(verify(sign(scope("ledger"), 1, f), SIGNER.getPublic()).isEmpty(), missing);
    }
    var f = facts();
    f.put("disposition", "BLOCKED_LEGAL");
    assertTrue(verify(sign(scope("ledger"), 1, f), SIGNER.getPublic()).isEmpty());
    f = facts();
    f.put("closed", false);
    assertTrue(verify(sign(scope("ledger"), 1, f), SIGNER.getPublic()).isEmpty());
  }

  @Test
  void terminalRawPayloadHasIndependentClock() {
    var f = new TreeMap<String, Object>();
    f.put("terminalAt", "2016-02-29T06:00:00Z");
    f.put("settlementState", "UNKNOWN");
    f.put("disposition", "ERASE_AUTHORIZED");
    f.put("sourceEvidenceRef", UUID.randomUUID().toString());
    assertTrue(verify(sign(scope("raw_provider_payload"), 1, f), SIGNER.getPublic()).isEmpty());
    f.put("settlementState", "TERMINAL");
    assertEquals("2016-03-30T06:00:00Z", evaluate("raw_provider_payload", f).deadline().toString());
  }

  @Test
  void missingApprovedAuthorityNeverStartsWork() {
    var factory = new DefaultListableBeanFactory();
    var config =
        new BillingRetentionConfiguration(
            factory.getBeanProvider(BillingRetentionConfiguration.Authority.class),
            factory.getBeanProvider(ManagedDomainReads.class));
    assertEquals(
        BillingRetentionWorker.Outcome.HELD, config.sweep().single().block(Duration.ofSeconds(1)));
  }
}
