package ru.taska.issuestorage;

import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Общий порядок SQL-блокировок для переноса типов, создания и изменения issue. */
final class TypeMigrationFence {
  private TypeMigrationFence() {}

  static Mono<Void> lockProject(DatabaseClient db, UUID tenant, UUID project) {
    return lockProject(db, tenant, project, false);
  }

  static Mono<Void> lockProject(DatabaseClient db, UUID tenant, UUID project, boolean exclusive) {
    return db.sql(
            "INSERT INTO taska.project_counters(tenant_id,project_id) VALUES(:t,:p) ON"
                + " CONFLICT(tenant_id,project_id) DO NOTHING")
        .bind("t", tenant)
        .bind("p", project)
        .then()
        .then(
            db.sql(
                    "SELECT retired_at IS NOT NULL AS retired FROM taska.project_counters WHERE"
                        + " tenant_id=:t AND project_id=:p "
                        + (exclusive ? "FOR UPDATE" : "FOR SHARE"))
                .bind("t", tenant)
                .bind("p", project)
                .map((r, m) -> Boolean.TRUE.equals(r.get("retired", Boolean.class)))
                .one()
                .switchIfEmpty(
                    Mono.error(
                        new DomainException(DomainStatus.DATA_LOSS, "PROJECT_COUNTER_MISSING")))
                .flatMap(
                    retired ->
                        retired
                            ? Mono.error(
                                new DomainException(DomainStatus.NOT_FOUND, "PROJECT_NOT_FOUND"))
                            : Mono.empty()));
  }

  static Mono<Void> requireFree(
      DatabaseClient db, UUID tenant, UUID project, Collection<String> types) {
    if (types.isEmpty()) return Mono.empty();
    return db.sql(
            "SELECT EXISTS(SELECT 1 FROM taska.type_migration_fences WHERE tenant_id=:t AND"
                + " project_id=:p AND issue_type IN (:types) AND active) AS blocked")
        .bind("t", tenant)
        .bind("p", project)
        .bind("types", types)
        .map((r, m) -> Boolean.TRUE.equals(r.get("blocked", Boolean.class)))
        .one()
        .flatMap(
            blocked ->
                blocked
                    ? Mono.error(
                        new DomainException(
                            DomainStatus.ABORTED,
                            "TYPE_OPERATION_PENDING",
                            Map.of("reason", "ISSUE_TYPE_OPERATION_PENDING")))
                    : Mono.empty());
  }
}
