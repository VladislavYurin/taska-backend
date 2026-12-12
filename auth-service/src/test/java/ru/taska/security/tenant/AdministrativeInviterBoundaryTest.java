package ru.taska.security.tenant;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.b2b.v1.CheckAdministrativeInviterRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.security.notification.InvitationAccountRpc;
import ru.taska.util.DirectoryInput;

class AdministrativeInviterBoundaryTest {
  @Test
  void wireClaimsOrAnotherServiceCannotReadAdministrativeAuthority() throws Exception {
    var db = mock(DatabaseClient.class);
    var rpc = new InvitationAccountRpc(db, mock(DirectoryInput.class));
    var claims = TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setTenantId(UUID.randomUUID().toString()).setServicePurpose("membership")
        .setServiceIdentity("tenant-service").setIssuerService("tenant-service")
        .addScopes("invitation:issuer").setAction("checkAdministrativeInviter").build();
    var q = CheckAdministrativeInviterRequest.newBuilder()
        .setContext(RequestContext.newBuilder().setContext(claims))
        .setInviterId(UUID.randomUUID().toString()).setAccountGeneration(1).build();
    StepVerifier.create(rpc.checkAdministrativeInviter(Mono.just(q)))
        .expectErrorMatches(e -> Status.fromThrowable(e).getCode() == Status.Code.UNAUTHENTICATED)
        .verify();
    for (var c : List.of(
        claims.toBuilder().setServiceIdentity("notification-service").build(),
        claims.toBuilder().setIssuerService("api-gateway").build(),
        claims.toBuilder().clearTenantId().build(),
        claims.toBuilder().setActorUserId(q.getInviterId()).build(),
        claims.toBuilder().setServicePurpose("INVITATION_ACCEPTANCE").build(),
        claims.toBuilder().setAction("findInvitationAccount").build(),
        claims.toBuilder().addScopes("write").build())) {
      var verified = new VerifiedTenantContext(
          c.hasActorUserId() ? c.getActorUserId() : null, c.hasTenantId() ? c.getTenantId() : null,
          UUID.randomUUID().toString(), c.getAction(), Set.copyOf(c.getScopesList()),
          RequestContext.newBuilder().setContext(c).build().toByteArray());
      var result = Context.current().withValue(RpcContextBridge.INBOUND, verified)
          .call(() -> rpc.checkAdministrativeInviter(Mono.just(q)));
      StepVerifier.create(result).expectErrorMatches(e -> e instanceof StatusRuntimeException status
          && status.getStatus().getCode() == Status.Code.PERMISSION_DENIED).verify();
    }
    verifyNoInteractions(db);
  }
}
