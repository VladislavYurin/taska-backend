package ru.taska.tenant;

import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CheckAdministrativeInviterRequest;
import ru.taska.api.b2b.v1.InvitationAccountServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationAccountServiceGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

/** Auth owns the account generation. An unavailable check must never revoke an invitation. */
@Component
final class AdministrativeInviters {
  private record Sender(UUID user, long generation) {}

  private final TenantTransactionExecutor transactions;
  private final ObjectProvider<ManagedDomainReads> clients;

  AdministrativeInviters(TenantTransactionExecutor transactions, ObjectProvider<ManagedDomainReads> clients) {
    this.transactions = transactions;
    this.clients = clients;
  }

  // The issuer and its generation are immutable. Re-read state and proof in the caller's final transaction.
  Mono<Boolean> current(UUID tenant, UUID invitation) {
    return transactions.execute(db -> db.sql("""
        SELECT inviter_id,inviter_version FROM taska.tenant_invitations
        WHERE tenant_id=:tenant AND id=:invite AND administrative_inviter
          AND state='PENDING' AND expires_at>clock_timestamp()
        """).bind("tenant", tenant).bind("invite", invitation)
        .map((r, m) -> new Sender(r.get("inviter_id", UUID.class), r.get("inviter_version", Long.class)))
        .one())
        .flatMap(sender -> check(tenant, sender))
        .defaultIfEmpty(true);
  }

  private Mono<Boolean> check(UUID tenant, Sender sender) {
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
    }).onErrorMap(error -> unavailable());
  }

  private static RuntimeException unavailable() {
    return TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }
}
