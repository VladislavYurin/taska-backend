package ru.taska.billing;

import java.time.OffsetDateTime;
import java.util.*;
import ru.taska.api.b2b.v1.*;
import tools.jackson.databind.json.JsonMapper;

/** Shared immutable catalog projection for list and announced subscription terms. */
final class CatalogPlanViews {
  private static final JsonMapper json = JsonMapper.builder().build();

  private CatalogPlanViews() {}

  static PlanVersion map(Map<String, Object> row) {
    var p =
        PlanVersion.newBuilder()
            .setId(row.get("id").toString())
            .setCode(row.get("plan_code").toString())
            .setVersion(row.get("version").toString())
            .setMaxAttachmentBytes(row.get("max_attachment_bytes").toString())
            .setName(row.get("name").toString())
            .setKind(PlanVersion.KindValue.valueOf("KIND_" + row.get("kind")))
            .setPrice(
                Money.newBuilder()
                    .setAmountMinor(row.get("price_minor").toString())
                    .setCurrency(Money.CurrencyValue.CURRENCY_EUR)
                    .setExponent(2))
            .setPeriod(PlanVersion.PeriodValue.valueOf("PERIOD_" + row.get("period")))
            .setState(
                row.get("published_at") == null
                    ? PlanVersion.StateValue.STATE_DRAFT
                    : PlanVersion.StateValue.STATE_PUBLISHED);
    if (row.get("published_at") != null)
      p.setPublishedAt(((OffsetDateTime) row.get("published_at")).toInstant().toString());
    for (var entry :
        Map.of(
                QuotaLimit.KindValue.KIND_PROJECT,
                "max_projects",
                QuotaLimit.KindValue.KIND_SEAT,
                "max_members",
                QuotaLimit.KindValue.KIND_STORAGE_BYTES,
                "max_storage_bytes",
                QuotaLimit.KindValue.KIND_TASK_LIFETIME,
                "max_tasks_per_project")
            .entrySet()
            .stream()
            .sorted(Map.Entry.comparingByKey())
            .toList()) {
      var q = QuotaLimit.newBuilder().setKind(entry.getKey());
      Object value = row.get(entry.getValue());
      if (value == null) q.setUnlimited(true);
      else q.setLimit(value.toString());
      p.addLimits(q);
    }
    String features =
        row.get("features") instanceof io.r2dbc.postgresql.codec.Json j
            ? j.asString()
            : row.get("features").toString();
    p.addAllCapabilities(Arrays.asList(json.readValue(features, String[].class)));
    return p.build();
  }
}
