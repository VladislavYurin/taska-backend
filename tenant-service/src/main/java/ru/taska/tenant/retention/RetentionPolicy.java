package ru.taska.tenant.retention;

import java.time.*;
import java.util.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** A dataset is chosen by its owner. No caller-supplied duration, action or purpose is trusted. */
public final class RetentionPolicy {
  public record Book(
      UUID bookId,
      UUID fiscalPeriodId,
      long closingRevision,
      Instant lastEntryAt,
      UUID sourceEvidenceRef,
      boolean closed) {}

  public record Facts(
      String owner,
      String dataset,
      String anchor,
      Instant start,
      boolean confirmed,
      boolean extensionsVerified,
      Map<String, Instant> extensions,
      Book book,
      UUID legalCase,
      boolean ossApplies) {
    public Facts {
      extensions = Map.copyOf(extensions);
    }
  }

  public enum Action {
    ERASE,
    ANONYMIZE,
    RESTRICT
  }

  public record Decision(
      String retentionClass,
      List<String> legalBasis,
      Instant deadline,
      Action action,
      String reason) {
    public boolean due() {
      return reason.equals("DUE");
    }
  }

  private final Map<String, JsonNode> rules = new HashMap<>();
  private static final JsonMapper JSON = JsonMapper.builder().build();

  public RetentionPolicy(String source) {
    var p = JSON.readTree(source);
    if (!"ES_V1".equals(p.path("schema_version").asString(""))
        || !"ES".equals(p.path("jurisdiction").asString(""))
        || p.path("policies").size() != 12)
      throw new IllegalStateException("POLICY_NOT_CONFIGURED");
    for (var r : p.path("policies")) {
      if (r.path("legal_basis").isEmpty() || r.path("anchor").asString("").isBlank())
        throw new IllegalStateException("POLICY_NOT_CONFIGURED");
      for (var d : r.path("datasets")) {
        if (rules.putIfAbsent(d.asString(), r) != null)
          throw new IllegalStateException("POLICY_NOT_CONFIGURED");
      }
    }
    if (rules.size() != 31) throw new IllegalStateException("POLICY_NOT_CONFIGURED");
  }

  private static Decision held() {
    return new Decision("UNKNOWN", List.of(), null, Action.RESTRICT, "POLICY_NOT_CONFIGURED");
  }

  private static List<String> values(JsonNode n) {
    List<String> result = new ArrayList<>();
    for (var v : n) result.add(v.asString());
    return List.copyOf(result);
  }

  public Decision evaluate(Facts source, Instant now) {
    var rule = rules.get(source.dataset());
    if (rule == null
        || !rule.path("owner").asString().equals(source.owner())
        || !rule.path("anchor").asString().equals(source.anchor())
        || source.start() == null
        || !source.confirmed()
        || source.start().isAfter(now)) return held();
    String kind = rule.path("id").asString();
    var extensions = values(rule.path("extension_fields"));
    if (!extensions.containsAll(source.extensions().keySet())
        || (!extensions.isEmpty() && !source.extensionsVerified())) return held();
    if (("CONTRACT_CLAIM".equals(kind) || source.extensions().containsKey("claimRetentionUntil"))
        && source.legalCase() == null) return held();
    if ("FINANCIAL_RECORD".equals(kind)) {
      Book book = source.book();
      if (book == null
          || !book.closed()
          || book.bookId() == null
          || book.fiscalPeriodId() == null
          || book.closingRevision() < 1
          || book.sourceEvidenceRef() == null
          || !source.start().equals(book.lastEntryAt())) return held();
    }
    if ("TAX_OSS_RECORD".equals(kind) && !source.ossApplies()) return held();
    var basis = values(rule.path("legal_basis"));
    if ("FREE_ELIGIBILITY".equals(kind)) {
      var review =
          source
              .start()
              .atOffset(ZoneOffset.UTC)
              .plusMonths(rule.path("review_interval_months").asInt())
              .toInstant();
      return new Decision(
          kind,
          basis,
          review,
          Action.RESTRICT,
          now.isBefore(review) ? "NOT_DUE" : "PURPOSE_REVIEW_REQUIRED");
    }
    var duration = rule.path("duration");
    int count = duration.path("value").asInt(0);
    if (count <= 0) return held();
    Instant deadline =
        switch (duration.path("unit").asString("")) {
          case "DAYS" -> source.start().plus(Duration.ofDays(count));
          case "CALENDAR_YEARS" ->
              source.start().atOffset(ZoneOffset.UTC).plusYears(count).toInstant();
          default -> null;
        };
    if (deadline == null) return held();
    for (Instant extension : source.extensions().values())
      if (extension.isAfter(deadline)) deadline = extension;
    var action =
        switch (rule.path("final_action").asString("")) {
          case "ERASE_ACTIVE_COPIES_AND_EXECUTE_LEGAL_BLOCK_DISPOSITION" -> Action.ANONYMIZE;
          case "LEGAL_BLOCK_DISPOSITION_THEN_ERASE" -> Action.RESTRICT;
          case "ERASE_AFTER_LEGAL_DISPOSITION",
              "ERASE_RAW_KEEP_MINIMAL_FINANCIAL_FACTS",
              "ERASE",
              "ERASE_ACTIVE_VERSIONS_EXCEPT_SCOPED_LEGAL_HOLD" ->
              Action.ERASE;
          default -> null;
        };
    if (action == null) return held();
    if (kind.equals("DELETED_PROFILE") && !source.dataset().equals("deleted_account_profile"))
      action = Action.ERASE;
    return new Decision(kind, basis, deadline, action, now.isBefore(deadline) ? "NOT_DUE" : "DUE");
  }
}
