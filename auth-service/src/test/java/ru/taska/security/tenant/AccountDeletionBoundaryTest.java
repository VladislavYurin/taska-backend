package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.*;
import java.util.*;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.account.*;

class AccountDeletionBoundaryTest {
  final AccountDeletionStore store = mock(AccountDeletionStore.class);
  final AccountDeletionOutbox outbox = mock(AccountDeletionOutbox.class);
  final AccountDeletionRpc rpc = new AccountDeletionRpc(store, outbox);

  @Test
  void absentDownstreamRpcIsTemporaryUnavailable() throws Exception {
    var c =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("api-gateway")
            .setServiceIdentity("api-gateway")
            .setServicePurpose("ACCOUNT_SECURITY")
            .setAction("getAccountDeletionPrerequisites")
            .addScopes("account-security:read")
            .build();
    when(store.prerequisites("owned"))
        .thenReturn(Mono.error(Status.UNIMPLEMENTED.asRuntimeException()));
    var failure =
        assertThrows(
            StatusRuntimeException.class,
            () ->
                inbound(
                        c,
                        () ->
                            rpc.prerequisites(
                                Mono.just(
                                    AccountDeletionReadRequest.newBuilder()
                                        .setBearer("owned")
                                        .build())))
                    .block());
    assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
    assertEquals(
        "DEPENDENCY_UNAVAILABLE",
        mapper.GrpcErrorDetails.decode(failure.getTrailers()).get("code"));
  }

  <T> Mono<T> inbound(TrustedTenantContext claims, Supplier<Mono<T>> action) throws Exception {
    var c =
        new VerifiedTenantContext(
            claims.hasActorUserId() ? claims.getActorUserId() : null,
            claims.hasTenantId() ? claims.getTenantId() : null,
            UUID.randomUUID().toString(),
            claims.getAction(),
            Set.copyOf(claims.getScopesList()),
            RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return Context.current().withValue(RpcContextBridge.INBOUND, c).call(action::get);
  }

  @Test
  void rawWireClaimsDoNotAuthorizeAndExactGatewayServiceIsRequired() throws Exception {
    var q =
        AccountDeletionStartRequest.newBuilder()
            .setBearer("owned")
            .setChannel("EMAIL")
            .setClientAddress("owned-ip")
            .setMutation(
                MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()))
            .build();
    var c =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("api-gateway")
            .setServiceIdentity("api-gateway")
            .setServicePurpose("ACCOUNT_SECURITY")
            .setAction("createAccountDeletionChallenge")
            .addScopes("account-security:write");
    assertThrows(
        StatusRuntimeException.class,
        () ->
            rpc.start(
                    Mono.just(
                        q.toBuilder()
                            .setContext(RequestContext.newBuilder().setContext(c))
                            .build()))
                .block());
    for (var bad :
        List.of(
            c.clone().setActorUserId(UUID.randomUUID().toString()).build(),
            c.clone().setTenantId(UUID.randomUUID().toString()).build(),
            c.clone().setIssuerService("auth-service").build(),
            c.clone().setServicePurpose("ACCOUNT_RECOVERY").build(),
            c.clone().setAction("deleteAccount").build(),
            c.clone().addScopes("account-security:read").build(),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT).build())) {
      var e =
          assertThrows(
              StatusRuntimeException.class,
              () -> inbound(bad, () -> rpc.start(Mono.just(q))).block());
      assertEquals(Status.Code.PERMISSION_DENIED, e.getStatus().getCode());
    }
    verifyNoInteractions(store);
    when(store.start(
            "owned", "EMAIL", "owned-ip", UUID.fromString(q.getMutation().getIdempotencyKey())))
        .thenReturn(Mono.just(AccountDeletionChallenge.getDefaultInstance()));
    assertNotNull(inbound(c.build(), () -> rpc.start(Mono.just(q))).block());
  }
}
