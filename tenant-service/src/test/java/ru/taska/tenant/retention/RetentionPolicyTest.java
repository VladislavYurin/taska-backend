package ru.taska.tenant.retention;

import static org.junit.jupiter.api.Assertions.*;
import static ru.taska.tenant.retention.RetentionPolicy.*;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;

class RetentionPolicyTest {
  static RetentionPolicy policy;
  static final Instant start = Instant.parse("2024-02-29T15:40:00Z");

  @BeforeAll
  static void load() throws Exception {
    String matrix = Files.readString(Path.of("../docs/b2b/schemas/retention-policy.json"));
    String migration =
        Files.readString(Path.of("src/main/resources/db/changelog/0027-retention-policy.sql"));
    assertTrue(migration.contains("$es$" + System.lineSeparator() + matrix + "$es$::jsonb"));
    policy = new RetentionPolicy(matrix);
  }

  private Facts facts(String owner, String dataset, String anchor) {
    return new Facts(owner, dataset, anchor, start, true, true, Map.of(), null, null, false);
  }

  @Test
  void exactBoundaryForProfileWorkAndCopies() {
    for (var f :
        List.of(
            facts("auth-service", "deleted_account_profile", "ACCOUNT_TOMBSTONED_AT"),
            facts("resource-owner-service", "tenant_workfiles", "TENANT_TOMBSTONED_AT"),
            facts("platform-operations", "backup_copies", "ORIGINAL_CAPTURED_AT"))) {
      Instant deadline = start.plus(Duration.ofDays(f.dataset().equals("backup_copies") ? 35 : 30));
      assertFalse(policy.evaluate(f, deadline.minusNanos(1)).due());
      assertTrue(policy.evaluate(f, deadline).due());
    }
    assertFalse(
        policy
            .evaluate(facts("platform-operations", "backup_copies", "COPIED_AT"), Instant.MAX)
            .due());
    assertFalse(
        policy
            .evaluate(
                facts("auth-service", "tenant_workfiles", "TENANT_TOMBSTONED_AT"), Instant.MAX)
            .due());
  }

  @Test
  void closedBookAndExtensions() {
    var book = new Book(UUID.randomUUID(), UUID.randomUUID(), 4, start, UUID.randomUUID(), true);
    Instant deadline = Instant.parse("2030-02-28T15:40:00Z");
    var f =
        new Facts(
            "billing-service",
            "ledger",
            "BOOK_LAST_ENTRY_AT",
            start,
            true,
            true,
            Map.of(),
            book,
            null,
            false);
    assertFalse(policy.evaluate(f, deadline.minusNanos(1)).due());
    assertTrue(policy.evaluate(f, deadline).due());
    var extended =
        new Facts(
            f.owner(),
            f.dataset(),
            f.anchor(),
            start,
            true,
            true,
            Map.of(
                "taxPrescriptionAt",
                deadline.plusSeconds(5),
                "claimRetentionUntil",
                deadline.plusSeconds(3)),
            book,
            UUID.randomUUID(),
            false);
    assertEquals(deadline.plusSeconds(5), policy.evaluate(extended, deadline).deadline());
    assertFalse(policy.evaluate(facts(f.owner(), f.dataset(), f.anchor()), deadline).due());
    assertFalse(
        policy
            .evaluate(
                new Facts(
                    f.owner(),
                    f.dataset(),
                    f.anchor(),
                    start,
                    true,
                    false,
                    Map.of(),
                    book,
                    null,
                    false),
                deadline)
            .due());
  }

  @Test
  void separateAuditAndFreeAndUnknownData() {
    Instant inAYear = start.atOffset(ZoneOffset.UTC).plusYears(1).toInstant();
    assertEquals(
        Action.RESTRICT,
        policy
            .evaluate(facts("admin-service", "admin_security_audit", "EVENT_AT"), inAYear)
            .action());
    assertEquals(
        "PURPOSE_REVIEW_REQUIRED",
        policy
            .evaluate(
                facts("tenant-service", "free_live_company_binding", "FREE_FIRST_CONSUMED_AT"),
                inAYear)
            .reason());
    assertEquals(
        "POLICY_NOT_CONFIGURED",
        policy.evaluate(facts("billing-service", "unknown", "EVENT_AT"), inAYear).reason());
  }
}
