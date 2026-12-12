package ru.taska.notificationstorage;

import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.TenantCleanupOwner;

@GrpcService
@org.springframework.context.annotation.Profile("tenant-storage")
public final class NotificationTenantCleanup extends TenantCleanupOwner {
  private final TenantTransactionExecutor tx;

  public NotificationTenantCleanup(
      ObjectProvider<ManagedDomainReads> clients, io.r2dbc.spi.ConnectionFactory factory) {
    super("notification-service", clients);
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  protected Mono<Boolean> clean(UUID t, UUID operation, UUID actor) {
    return tx.execute(db -> clean(db, t, operation, actor));
  }

  private Mono<Boolean> clean(DatabaseClient db, UUID t, UUID operation, UUID actor) {
    return db.sql(
            "INSERT INTO taska.tenant_cleanup_receipts(tenant_id,operation_id) VALUES(:t,:op) ON"
                + " CONFLICT DO NOTHING")
        .bind("t", t)
        .bind("op", operation)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql("DELETE FROM taska.notification_delivery_requests WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql("DELETE FROM taska.invitation_email_deliveries WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql("DELETE FROM taska.notifications WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql("DELETE FROM taska.notification_preferences WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .thenReturn(true);
  }
}
