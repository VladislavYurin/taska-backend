package ru.taska.security.account;

import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.security.tenant.TenantCleanupOwner;

@GrpcService
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(
    name = "taska.b2b.sessions.enabled",
    havingValue = "true")
public class AuthTenantCleanup extends TenantCleanupOwner {
  private final org.springframework.transaction.reactive.TransactionalOperator tx;
  private final DatabaseClient db;

  public AuthTenantCleanup(
      ObjectProvider<ManagedDomainReads> clients,
      DatabaseClient db,
      @org.springframework.beans.factory.annotation.Qualifier("transactionalOperator")
          org.springframework.transaction.reactive.TransactionalOperator tx) {
    super("auth-service", clients);
    this.db = db;
    this.tx = tx;
  }

  @Override
  protected Mono<Boolean> clean(UUID t, UUID operation, UUID actor) {
    return tx.transactional(
        db.sql(
                "INSERT INTO taska.tenant_closures(tenant_id,operation_id) VALUES (:t,:op)"
                    + " ON CONFLICT (tenant_id) DO NOTHING")
            .bind("t", t)
            .bind("op", operation)
            .fetch()
            .rowsUpdated()
            .then(
                db.sql("SELECT operation_id FROM taska.tenant_closures WHERE tenant_id=:t")
                    .bind("t", t)
                    .map((r, m) -> r.get("operation_id", UUID.class))
                    .one())
            .filter(operation::equals)
            .switchIfEmpty(Mono.error(TenantCleanupOwner.denied()))
            .flatMap(receipt -> clean(db, t)));
  }

  private Mono<Boolean> clean(DatabaseClient db, UUID t) {
    return db.sql(
            "UPDATE taska.tenant_sessions SET revoked_at=clock_timestamp() WHERE tenant_id=:t AND"
                + " revoked_at IS NULL")
        .bind("t", t)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    UPDATE taska.personal_access_tokens p SET revoked_at=clock_timestamp(),revoked_reason='TENANT_CLOSED'
                    FROM taska.integration_grants g WHERE g.id=p.integration_grant_id AND g.tenant_id=:t
                      AND g.scope_type='ONE_TENANT' AND p.revoked_at IS NULL
                    """)
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    """
                    UPDATE taska.integration_grants SET revoked_at=clock_timestamp(),version=version+1
                    WHERE tenant_id=:t AND scope_type='ONE_TENANT' AND revoked_at IS NULL
                    """)
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    """
                    UPDATE taska.confirmation_challenges SET enqueue_after=NULL,attempts=max_attempts
                    WHERE target_id=:t AND purpose='DELETE_TENANT' AND consumed_at IS NULL AND attempts<max_attempts
                    """)
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .thenReturn(true);
  }
}
