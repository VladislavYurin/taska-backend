package ru.taska.tenant;

import java.util.UUID;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

/** Stores the real actor and domain outcome after the domain transaction has completed. */
@Component
public final class AdministrativeRequestAudit {
  private final TenantTransactionExecutor transactions;

  public AdministrativeRequestAudit(TenantTransactionExecutor transactions) {
    this.transactions = transactions;
  }

  public <T> Mono<T> record(Mono<T> work) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (!AdministrativeAccess.selectedTarget(RpcContextBridge.details(c).getContext()))
                return work;
              return work.materialize()
                  .flatMap(
                      signal ->
                          transactions
                              .execute(
                                  db ->
                                      db.sql(
                                              "INSERT INTO"
                                                  + " taska.administrative_request_audit(id,tenant_id,actor_id,action,request_id,result)"
                                                  + " VALUES(:id,:tenant,:actor,:action,:request,:result)")
                                          .bind("id", UUID.randomUUID())
                                          .bind("tenant", UUID.fromString(c.tenantId()))
                                          .bind("actor", UUID.fromString(c.actorId()))
                                          .bind("action", c.action())
                                          .bind("request", c.requestId())
                                          .bind(
                                              "result", signal.isOnError() ? "DENIED" : "SUCCEEDED")
                                          .fetch()
                                          .rowsUpdated())
                              .then(Mono.just(signal)))
                  .dematerialize();
            });
  }
}
