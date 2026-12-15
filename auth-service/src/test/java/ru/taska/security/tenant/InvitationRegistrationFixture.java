package ru.taska.security.tenant;

import io.grpc.Context;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.PasswordHashService;
import ru.taska.security.notification.InvitationRegistrationRpc;
import ru.taska.util.DirectoryInput;
import ru.taska.util.PasswordValidator;

/** Calls the registration handlers with the inbound service context of an invitation acceptance. */
public final class InvitationRegistrationFixture {
  private final InvitationRegistrationRpc rpc;

  public InvitationRegistrationFixture(DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator transactions,
      DirectoryInput input, PasswordValidator validator, PasswordHashService passwords) {
    rpc = new InvitationRegistrationRpc(db, transactions, input, validator, passwords);
  }

  private <T> Mono<T> call(UUID tenant, String issuer, String action, Supplier<Mono<T>> handler)
      throws Exception {
    var claims = TrustedTenantContext.newBuilder().setTenantId(tenant.toString()).setAction(action)
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setIssuerService(issuer).setServiceIdentity(issuer).setServicePurpose("INVITATION_ACCEPTANCE")
        .addScopes("invitation:accept").build();
    var verified = new VerifiedTenantContext(null, claims.getTenantId(), UUID.randomUUID().toString(),
        action, Set.copyOf(claims.getScopesList()), RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return Context.current().withValue(RpcContextBridge.INBOUND, verified).call(handler::get);
  }

  public Mono<InvitationRegistrationGrant> stage(UUID tenant, UUID invitation, String email) throws Exception {
    var request = StageInvitationRegistrationRequest.newBuilder().setInvitationId(invitation.toString())
        .setTokenVersion(UUID.randomUUID().toString()).setRecipientEmail(email)
        .setExpiresAt(Instant.now().plusSeconds(300).toString()).build();
    return call(tenant, "tenant-service", "stageInvitationRegistration", () -> rpc.stage(Mono.just(request)));
  }

  public Mono<InvitationRegistrationGrant> register(UUID tenant, String grant, String password) throws Exception {
    var request = RegisterInvitationAccountRequest.newBuilder().setGrantId(grant)
        .setTermsAccepted(true).setDisplayName("Invited").setPassword(password).build();
    return call(tenant, "api-gateway", "registerInvitationAccount", () -> rpc.register(Mono.just(request)));
  }

  public Mono<InvitationInvitee> activate(UUID tenant, UUID invitation, String grant, UUID user) throws Exception {
    var request = ActivateInvitationAccountRequest.newBuilder().setInvitationId(invitation.toString())
        .setGrantId(grant).setUserId(user.toString()).build();
    return call(tenant, "tenant-service", "activateInvitationAccount", () -> rpc.activate(Mono.just(request)));
  }
}
