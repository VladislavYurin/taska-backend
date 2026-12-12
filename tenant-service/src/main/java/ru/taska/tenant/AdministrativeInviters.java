package ru.taska.tenant;

import io.grpc.Status;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CheckAdministrativeInviterRequest;
import ru.taska.api.b2b.v1.InvitationAccountServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationAccountServiceGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

/** Auth owns the account generation. An unavailable check must never revoke an invitation. */
@Component
final class AdministrativeInviters {
  record Sender(UUID user, long generation, boolean administrative) {
    static Sender from(io.r2dbc.spi.Row row) {
      return new Sender(row.get("inviter_id", UUID.class), row.get("inviter_version", Long.class),
          Boolean.TRUE.equals(row.get("administrative_inviter", Boolean.class)));
    }

    void requireSame(Sender current) {
      if (!equals(current))
        throw TenantRegistryService.fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND");
    }
  }

  private final TenantTransactionExecutor transactions;
  private final ObjectProvider<ManagedDomainReads> clients;

  AdministrativeInviters(TenantTransactionExecutor transactions, ObjectProvider<ManagedDomainReads> clients) {
    this.transactions = transactions;
    this.clients = clients;
  }

  // Delivery and expiry require an existing, live invitation in this tenant.
  Mono<Boolean> current(UUID tenant, UUID invitation) {
    return transactions.execute(db -> db.sql("""
        SELECT i.inviter_id,i.inviter_version,i.administrative_inviter FROM taska.tenant_invitations i
        WHERE i.tenant_id=:tenant AND i.id=:invite
          AND i.state='PENDING' AND i.expires_at>clock_timestamp()
          AND NOT taska.account_admission_closed(i.inviter_id)
          AND (i.administrative_inviter OR EXISTS (
            SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id AND m.user_id=i.inviter_id
              AND m.status='ACTIVE' AND m.role='TENANT_ADMIN' AND m.version=i.inviter_version))
        """).bind("tenant", tenant).bind("invite", invitation)
        .map((r, m) -> Sender.from(r))
        .one())
        .flatMap(sender -> sender.administrative() ? check(tenant, sender) : Mono.just(true))
        .defaultIfEmpty(false);
  }

  Mono<Boolean> check(UUID tenant, Sender sender) {
    if (!sender.administrative()) return Mono.error(new IllegalArgumentException("Expected administrative issuer"));
    return Mono.defer(() -> {
      var reads = clients.getIfAvailable();
      if (reads == null) return Mono.error(unavailable());
      return reads.service("membership", "auth-service",
          InvitationAccountServiceGrpc.getCheckAdministrativeInviterMethod().getFullMethodName(),
          "checkAdministrativeInviter", tenant, Set.of("invitation:issuer"),
          ctx -> CheckAdministrativeInviterRequest.newBuilder().setContext(ctx)
              .setInviterId(sender.user().toString()).setAccountGeneration(sender.generation()).build(),
          (q, auth) -> ReactorInvitationAccountServiceGrpc.newReactorStub(reads.channel("auth-service"))
              .withInterceptors(auth).checkAdministrativeInviter(q))
          .filter(reply -> reply.hasActive()).map(reply -> reply.getActive())
          .switchIfEmpty(Mono.error(unavailable()));
    }).onErrorMap(AdministrativeInviters::failure);
  }

  // The issuer's role lives in auth. Do not retain an approval across a contended SQL lock
  // or perform network I/O in a tenant transaction. A new attempt starts with a new auth read.
  <T> Mono<T> admit(UUID tenant, Sender sender, Function<DatabaseClient, Mono<T>> mutation) {
    return Mono.defer(() -> {
      long started = System.nanoTime();
      return check(tenant, sender).flatMap(active -> {
        if (!active) return Mono.error(TenantRegistryService.fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND"));
        return transactions.execute(db -> db.sql("SET LOCAL lock_timeout='1ms'").then()
            .then(Mono.defer(() -> {
              requireFresh(started);
              return mutation.apply(db);
            })).doOnSuccess(result -> requireFresh(started)))
            .onErrorMap(AdministrativeInviters::lockUnavailable, error -> unavailable());
      });
    });
  }

  private static void requireFresh(long started) {
    if (System.nanoTime() - started >= java.time.Duration.ofSeconds(1).toNanos()) throw unavailable();
  }

  private static boolean lockUnavailable(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause())
      if (cause instanceof io.r2dbc.spi.R2dbcException sql && "55P03".equals(sql.getSqlState())) return true;
    return false;
  }

  static Throwable failure(Throwable error) {
    if (error instanceof DomainException) return error;
    return switch (Status.fromThrowable(error).getCode()) {
      case PERMISSION_DENIED -> TenantRegistryService.fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
      case INVALID_ARGUMENT -> TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
      case UNAUTHENTICATED -> TenantRegistryService.fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED");
      default -> unavailable();
    };
  }

  private static RuntimeException unavailable() {
    return TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }
}
