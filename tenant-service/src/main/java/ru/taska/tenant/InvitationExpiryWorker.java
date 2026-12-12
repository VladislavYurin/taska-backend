package ru.taska.tenant;

import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.RpcContextSecurity;

@Component
final class InvitationExpiryWorker {
  private static final String RPC = "ru.taska.b2b.v1.TenantInvitationLifecycle/Expire";
  private record Candidate(UUID tenant, UUID invitation) {}

  private final AdministrativeInviters inviters;
  private final DatabaseClient routing;
  private final TenantTransactionExecutor transactions;
  private final SeatQuotaStore seats;
  private final ObjectProvider<ManagedServiceContexts> contexts;

  InvitationExpiryWorker(DatabaseClient routing, TenantTransactionExecutor transactions,
      SeatQuotaStore seats, ObjectProvider<ManagedServiceContexts> contexts, AdministrativeInviters inviters) {
    this.inviters = inviters;
    this.routing = routing;
    this.transactions = transactions;
    this.seats = seats;
    this.contexts = contexts;
  }

  @Scheduled(fixedDelayString = "${taska.tenant.invitation-expiry-poll-ms:5000}")
  Mono<Void> poll() {
    return Mono.defer(() -> {
      var authority = contexts.getIfAvailable();
      if (authority == null) return Mono.empty();
      // Маршрутизация выдаёт идентификаторы. Полномочие для изменения проверяется отдельно.
      return routing.sql("""
          WITH candidates AS (
            SELECT event_id FROM taska.invitation_private_dispatch
            WHERE expiry_checked_at IS NULL AND expiry_retry_at<=clock_timestamp()
            ORDER BY expiry_retry_at,expires_at,event_id LIMIT 32 FOR UPDATE SKIP LOCKED
          )
          UPDATE taska.invitation_private_dispatch d SET expiry_retry_at=clock_timestamp()+interval '20 seconds'
          FROM candidates c WHERE d.event_id=c.event_id
          RETURNING d.tenant_id,d.invitation_id
          """).map((row, metadata) -> new Candidate(row.get("tenant_id", UUID.class),
              row.get("invitation_id", UUID.class))).all().distinct()
          .concatMap(candidate -> authority.authorize("INVITATION_LIFECYCLE", "tenant-service", RPC,
                  "expireTenantInvitation", candidate.tenant(), Set.of("invitation:expire"),
                  new RpcContextSecurity.Policy(true, true))
              .flatMap(verified -> RpcContextBridge.install(
                  inviters.current(candidate.tenant(), candidate.invitation())
                      .flatMap(active -> transactions.execute(db -> reconcile(db, candidate, active))), verified))
              .onErrorComplete())
          .then();
    });
  }

  private Mono<Void> reconcile(DatabaseClient db, Candidate candidate, boolean active) {
    return db.sql("SELECT lifecycle FROM taska.tenants WHERE id=:tenant FOR UPDATE")
        .bind("tenant", candidate.tenant()).map((row, metadata) -> row.get("lifecycle", String.class))
        .one()
        .flatMap(lifecycle -> (active
                ? PendingInvitations.reconcile(db, candidate.tenant(), candidate.invitation())
                : PendingInvitations.revoke(db, candidate.tenant(), candidate.invitation()))
            .flatMap(closed -> closed == 0 || "DELETED".equals(lifecycle) ? Mono.empty()
                : seats.reconcileMemberships(db, candidate.tenant())))
        .then(db.sql("""
            UPDATE taska.invitation_private_dispatch d
            SET expiry_checked_at=CASE WHEN i.state<>'PENDING' OR d.secret_ref<>i.secret_ref
                    THEN clock_timestamp() ELSE NULL END,
                expiry_retry_at=least(i.expires_at,clock_timestamp()+interval '2 minutes')
            FROM taska.tenant_invitations i WHERE i.tenant_id=:tenant AND i.id=:invite
                AND d.tenant_id=i.tenant_id AND d.invitation_id=i.id AND d.expiry_checked_at IS NULL
            """).bind("tenant", candidate.tenant()).bind("invite", candidate.invitation())
            .fetch().rowsUpdated()).then();
  }
}
