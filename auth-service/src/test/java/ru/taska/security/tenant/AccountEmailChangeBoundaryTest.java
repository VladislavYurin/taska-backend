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

class AccountEmailChangeBoundaryTest {
  final EmailChangeStore store = mock(EmailChangeStore.class);
  final EmailChangeOutbox outbox = mock(EmailChangeOutbox.class);
  final EmailChangeRpc rpc = new EmailChangeRpc(store, outbox);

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
  void onlyOwnWebActorCanStartAndWireContextCannotMintAuthority() throws Exception {
    UUID actor = UUID.randomUUID(), session = UUID.randomUUID(), key = UUID.randomUUID();
    var q =
        StartEmailChangeRequest.newBuilder()
            .setNewEmail("new@example.invalid")
            .setCurrentPassword("Secret1!")
            .setClientAddress("127.0.0.1")
            .setMutation(MutationOptions.newBuilder().setIdempotencyKey(key.toString()))
            .build();
    var c =
        TrustedTenantContext.newBuilder()
            .setActorUserId(actor.toString())
            .setSessionId(session.toString())
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            .setAction("requestAccountEmailChange")
            .addScopes("account:write");
    for (var bad :
        List.of(
            c.clone().clearSessionId().build(),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT).build(),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_OAUTH).build(),
            c.clone().clearScopes().addScopes("account:read").build(),
            c.clone().setAction("confirmAccountEmailChange").build())) {
      var e =
          assertThrows(
              StatusRuntimeException.class,
              () -> inbound(bad, () -> rpc.start(Mono.just(q))).block());
      assertEquals(Status.Code.PERMISSION_DENIED, e.getStatus().getCode());
    }
    assertThrows(
        StatusRuntimeException.class,
        () ->
            rpc.start(
                    Mono.just(
                        q.toBuilder()
                            .setContext(RequestContext.newBuilder().setContext(c))
                            .build()))
                .block());
    verifyNoInteractions(store);
    when(store.start(
            actor, session, q.getNewEmail(), q.getCurrentPassword(), q.getClientAddress(), key))
        .thenReturn(Mono.just(EmailChangeChallenge.getDefaultInstance()));
    assertNotNull(inbound(c.build(), () -> rpc.start(Mono.just(q))).block());
    var tenant =
        c.clone()
            .setTenantId(UUID.randomUUID().toString())
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            .clearScopes()
            .addScopes("write")
            .build();
    assertNotNull(inbound(tenant, () -> rpc.start(Mono.just(q))).block());
    verify(store, times(2))
        .start(actor, session, q.getNewEmail(), q.getCurrentPassword(), q.getClientAddress(), key);
  }

  @Test
  void outboxRequiresExactSelfServicePurpose() throws Exception {
    var c =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("auth-service")
            .setServiceIdentity("auth-service")
            .setServicePurpose("ACCOUNT_SECURITY")
            .setAction("runEmailChangeOutbox")
            .addScopes("account-security:dispatch");
    for (var bad :
        List.of(
            c.clone().setServicePurpose("ACCOUNT_RECOVERY").build(),
            c.clone().setIssuerService("api-gateway").build(),
            c.clone().setActorUserId(UUID.randomUUID().toString()).build()))
      assertThrows(
          StatusRuntimeException.class,
          () ->
              inbound(
                      bad,
                      () ->
                          rpc.runOutbox(
                              Mono.just(RunEmailChangeOutboxRequest.getDefaultInstance())))
                  .block());
    verifyNoInteractions(outbox);
    when(outbox.run()).thenReturn(Mono.just(1));
    assertEquals(
        1,
        inbound(
                c.build(),
                () -> rpc.runOutbox(Mono.just(RunEmailChangeOutboxRequest.getDefaultInstance())))
            .block()
            .getDispatched());
  }
}
