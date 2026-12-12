package ru.taska.tenant.retention;

import java.time.Instant;
import java.time.OffsetDateTime;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.ReactiveHealthIndicator;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The definition is immutable for runtime roles. Never fall back to it if no version is effective.
 */
@Component("retentionPolicy")
final class RetentionConfiguration implements ReactiveHealthIndicator {
  record Version(long version, Instant now, RetentionPolicy policy) {}

  private final DatabaseClient db;

  RetentionConfiguration(DatabaseClient db) {
    this.db = db;
  }

  Mono<Version> current() {
    return db.sql(
            """
            SELECT v.version, clock_timestamp() AS checked_at, v.value::text AS policy,
              v.value_type='JSON' AND d.value_type='JSON' AND v.value=d.default_value AS valid
            FROM taska.platform_configuration_versions v
            JOIN taska.platform_configuration_definitions d ON d.key=v.key
            WHERE v.key='RETENTION_POLICY' AND v.effective_at<=clock_timestamp()
            ORDER BY v.effective_at DESC,v.version DESC LIMIT 1
            """)
        .map(
            (row, metadata) -> {
              if (!Boolean.TRUE.equals(row.get("valid", Boolean.class)))
                throw new IllegalStateException("POLICY_NOT_CONFIGURED");
              return new Version(
                  row.get("version", Long.class),
                  row.get("checked_at", OffsetDateTime.class).toInstant(),
                  new RetentionPolicy(row.get("policy", String.class)));
            })
        .one()
        .switchIfEmpty(Mono.error(new IllegalStateException("POLICY_NOT_CONFIGURED")));
  }

  @Override
  public Mono<Health> health() {
    return current()
        .map(v -> Health.up().build())
        .onErrorReturn(Health.down().withDetail("reason", "POLICY_NOT_CONFIGURED").build());
  }
}
