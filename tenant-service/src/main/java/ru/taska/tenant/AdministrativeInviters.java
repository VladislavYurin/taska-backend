package ru.taska.tenant;

import io.grpc.Status;
import java.util.Set;
import java.util.UUID;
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
        SELECT inviter_id,inviter_version,administrative_inviter FROM taska.tenant_invitations
        WHERE tenant_id=:tenant AND id=:invite
          AND state='PENDING' AND expires_at>clock_timestamp()
        """).bind("tenant", tenant).bind("invite", invitation)
        .map((r, m) -> Sender.from(r))
        .one())
        .flatMap(sender -> check(tenant, sender))
        .defaultIfEmpty(false);
  }

  Mono<Boolean> check(UUID tenant, Sender sender) {
    // The local transaction checks the membership and version of an ordinary inviter.
    if (!sender.administrative()) return Mono.just(true);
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
