package ru.taska.archive;

import static ru.taska.archive.ArchiveAudit.JSON;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import tools.jackson.databind.JsonNode;

/** Local operator only. No account is restored, and no document can be browsed. */
final class ArchiveCase {
  interface DataSource {
    Connection open() throws SQLException;
  }

  interface Archive {
    boolean ready(UUID tenant, UUID document) throws Exception;

    byte[] read(UUID tenant, UUID document) throws Exception;
  }

  interface Delivery {
    void send(ArchiveAuthority authority, Map<UUID, byte[]> documents) throws Exception;
  }

  record Permit(UUID id, String secret) {
    @Override
    public String toString() {
      return "[private permit]";
    }
  }

  private final DataSource audit;
  private final Archive archive;
  private final Delivery delivery;

  ArchiveCase(DataSource audit, Archive archive, Delivery delivery) {
    this.audit = audit;
    this.archive = archive;
    this.delivery = delivery;
  }

  Permit execute(String command, ArchiveAuthority a, String secret) throws Exception {
    try (var db = audit.open()) {
      var log = new ArchiveAudit(db, a);
      if (!a.current(command, log.now()) || log.receipt("CASE_CLOSED", null) != null) log.deny();
      if ("plan".equals(command)) {
        if (log.receipt("CASE_OPENED", null) != null || a.permitId() != null) log.deny();
        log.append("CASE_OPENED", null, scope(a));
        log.commit();
        return null;
      }
      if (!log.matchesCase() || !a.verified()) log.deny();
      JsonNode latest = log.receipt("DELIVERY_PERMITTED", null);
      if ("verify".equals(command)) {
        if (a.permitId() != null || !replaceable(log, a, latest)) log.deny();
        for (UUID id : a.documents()) if (!archive.ready(a.tenantId(), id)) log.deny();
        if (!a.current(command, log.now())) log.deny();
        var ticket = new byte[32];
        new SecureRandom().nextBytes(ticket);
        var permit =
            new Permit(
                UUID.randomUUID(), Base64.getUrlEncoder().withoutPadding().encodeToString(ticket));
        var details = verifiedScope(a);
        log.append("IDENTITY_VERIFIED", null, details);
        details.put("permitId", permit.id());
        details.put("ticketHash", hash(a, permit));
        details.put("ticketExpiresAt", log.now().plusSeconds(600).toString());
        details.put("ticketStatus", "ISSUED");
        log.append("DELIVERY_PERMITTED", permit.id(), details);
        log.commit();
        return permit;
      }

      if (!"deliver".equals(command)
          || a.permitId() == null
          || latest == null
          || !a.permitId().toString().equals(latest.path("permitId").asString())
          || secret == null
          || !secret.matches("[A-Za-z0-9_-]{43}")
          || !MessageDigest.isEqual(
              bytes(latest.path("ticketHash").asString()),
              bytes(hash(a, new Permit(a.permitId(), secret))))
          || log.receipt("DELIVERY_PERMIT_CONSUMED", a.permitId()) != null) log.deny();
      Instant expiry = Instant.parse(latest.path("ticketExpiresAt").asString());
      var details = verifiedScope(a);
      details.put("permitId", a.permitId());
      details.put("ticketHash", latest.path("ticketHash").asString());
      details.put("ticketExpiresAt", expiry.toString());
      details.put("ticketStatus", "CONSUMED");
      var now = log.now();
      if (!a.current(command, now) || !now.isBefore(expiry)) log.deny();
      log.append("DELIVERY_PERMIT_CONSUMED", a.permitId(), details);
      // A failure or lost response to this COMMIT must never fall through to the stream.
      try {
        log.commit();
      } catch (SQLException uncertain) {
        try {
          db.close();
        } catch (SQLException ignored) {
          /* Always consult the primary. */
        }
        try (var primary = audit.open()) {
          var check = new ArchiveAudit(primary, a);
          if (check.receipt("DELIVERY_PERMIT_CONSUMED", a.permitId()) != null) {
            check.append(
                "DELIVERY_FAILED", a.permitId(), Map.of("deliveryOutcome", "UNKNOWN_COMMIT"));
            check.commit();
          }
        }
        throw uncertain;
      }
    }

    try {
      var objects = new LinkedHashMap<UUID, byte[]>();
      for (UUID id : a.documents()) objects.put(id, archive.read(a.tenantId(), id));
      try (var db = audit.open()) {
        var log = new ArchiveAudit(db, a);
        var permit = log.receipt("DELIVERY_PERMIT_CONSUMED", a.permitId());
        var now = log.now();
        if (permit == null
            || !a.current(command, now)
            || !now.isBefore(Instant.parse(permit.path("ticketExpiresAt").asString()))) log.deny();
        log.append("STREAM_STARTED", a.permitId(), verifiedScope(a));
        log.commit();
      }
      delivery.send(a, objects);
    } catch (Exception failed) {
      outcome(a, false);
      throw failed;
    }
    outcome(a, true);
    return null;
  }

  private boolean replaceable(ArchiveAudit log, ArchiveAuthority a, JsonNode latest)
      throws SQLException {
    if (latest == null) return true;
    if (log.receipt("DELIVERY_CONFIRMED", null) != null || !a.noPriorDelivery()) return false;
    UUID previous = UUID.fromString(latest.path("permitId").asString());
    return log.receipt("DELIVERY_FAILED", previous) != null
        || !log.now()
            .isBefore(Instant.parse(latest.path("ticketExpiresAt").asString()).plusSeconds(120));
  }

  private void outcome(ArchiveAuthority a, boolean success) throws SQLException {
    try (var db = audit.open()) {
      var log = new ArchiveAudit(db, a);
      var details = verifiedScope(a);
      details.put("deliveryOutcome", success ? "CONFIRMED" : "FAILED");
      log.append(success ? "DELIVERY_CONFIRMED" : "DELIVERY_FAILED", a.permitId(), details);
      if (success) log.append("CASE_CLOSED", a.permitId(), details);
      log.commit();
    }
  }

  private static Map<String, Object> scope(ArchiveAuthority a) {
    var details = new LinkedHashMap<String, Object>();
    details.put("caseId", a.caseId());
    details.put("policyVersion", "ES_V1");
    details.put("documentIds", a.documents());
    details.put("archiveVersion", 1);
    details.put("reasonCode", "FINANCIAL_DOCUMENT_REQUEST");
    return details;
  }

  private static Map<String, Object> verifiedScope(ArchiveAuthority a) {
    var details = scope(a);
    details.put("verifiedRecipientRef", a.recipient());
    details.put("verificationMethod", a.method());
    details.put("verificationOutcome", a.authority());
    details.put("privateEvidenceRefs", a.evidence());
    details.put("deliveryChannelRef", a.channel());
    return details;
  }

  private static String hash(ArchiveAuthority a, Permit p) throws Exception {
    var bound =
        List.of(
            "archive-case/ES_V1",
            a.operatorId(),
            a.authVersion(),
            a.role(),
            a.tenantId(),
            verifiedScope(a),
            a.recipientKey().getEncoded(),
            p.id(),
            p.secret());
    return HexFormat.of()
        .formatHex(MessageDigest.getInstance("SHA-256").digest(JSON.writeValueAsBytes(bound)));
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.US_ASCII);
  }
}
