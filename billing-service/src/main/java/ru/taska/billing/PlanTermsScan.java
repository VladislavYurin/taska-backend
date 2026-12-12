package ru.taska.billing;

import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainStatus;

/** A short catalog transaction advances the UUID cursor before any tenant/network work. */
public final class PlanTermsScan {
  private final DatabaseClient catalog;
  private final TransactionalOperator tx;

  public PlanTermsScan(DatabaseClient catalog, TransactionalOperator tx) {
    this.catalog = catalog;
    this.tx = tx;
  }

  Mono<List<UUID>> claim(int limit) {
    return claim(limit, "plan-terms");
  }

  Mono<List<UUID>> wire(int limit) {
    return claim(limit, "wire-renewal");
  }

  private Mono<List<UUID>> claim(int limit, String cursor) {
    if (limit < 1 || limit > 20) return Mono.error(CatalogErrors.invalid());
    return catalog
        .sql("SELECT last_tenant_id FROM taska.catalog_notice_scan WHERE id=:cursor FOR UPDATE")
        .bind("cursor", cursor)
        .fetch()
        .one()
        .switchIfEmpty(
            Mono.error(CatalogErrors.fail(DomainStatus.UNAVAILABLE, "CATALOG_SCAN_NOT_CONFIGURED")))
        .flatMap(
            row ->
                read((UUID) row.get("last_tenant_id"), limit)
                    .flatMap(ids -> ids.isEmpty() ? read(null, limit) : Mono.just(ids)))
        .flatMap(
            ids -> {
              var update =
                  catalog
                      .sql(
                          "UPDATE taska.catalog_notice_scan SET last_tenant_id=:id WHERE"
                              + " id=:cursor")
                      .bind("cursor", cursor);
              update =
                  ids.isEmpty()
                      ? update.bindNull("id", UUID.class)
                      : update.bind("id", ids.getLast());
              return update.fetch().rowsUpdated().thenReturn(ids);
            })
        .as(tx::transactional);
  }

  private Mono<List<UUID>> read(UUID after, int limit) {
    var select =
        catalog
            .sql(
                "SELECT tenant_id FROM taska.catalog_subscriber_routes WHERE (:after::uuid IS NULL"
                    + " OR tenant_id>:after::uuid) ORDER BY tenant_id LIMIT :limit")
            .bind("limit", limit);
    select = after == null ? select.bindNull("after", UUID.class) : select.bind("after", after);
    return select.map((r, m) -> r.get("tenant_id", UUID.class)).all().collectList();
  }
}
