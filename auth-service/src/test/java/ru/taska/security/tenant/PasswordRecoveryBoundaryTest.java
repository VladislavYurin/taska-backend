package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.*;
import java.util.*;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.recovery.*;

class PasswordRecoveryBoundaryTest {
  final PasswordRecoveryStore store = mock(PasswordRecoveryStore.class);
  final RecoveryOutbox outbox = mock(RecoveryOutbox.class);
  final PasswordRecoveryRpc rpc = new PasswordRecoveryRpc(store, outbox);
  final RecoveryPrivateSourceRpc source = new RecoveryPrivateSourceRpc(store);

  TrustedTenantContext.Builder service() {
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
        .setIssuerService("api-gateway")
        .setServiceIdentity("api-gateway")
        .setServicePurpose("ACCOUNT_RECOVERY")
        .setAction("requestPasswordRecovery")
        .addScopes("recovery:request");
  }

  <T> Mono<T> inbound(TrustedTenantContext claims, Supplier<Mono<T>> action) throws Exception {
    var verified =
        new VerifiedTenantContext(
            claims.hasActorUserId() ? claims.getActorUserId() : null,
            claims.hasTenantId() ? claims.getTenantId() : null,
            UUID.randomUUID().toString(),
            claims.getAction(),
            Set.copyOf(claims.getScopesList()),
            RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return Context.current().withValue(RpcContextBridge.INBOUND, verified).call(action::get);
  }

  void denied(Mono<?> work) {
    StepVerifier.create(work)
        .expectErrorMatches(
            e ->
                e instanceof StatusRuntimeException s
                    && s.getStatus().getCode() == Status.Code.PERMISSION_DENIED)
        .verify();
  }

  RequestPasswordRecoveryRpcRequest request() {
    return RequestPasswordRecoveryRpcRequest.newBuilder()
        .setEmail("owner@example.invalid")
        .setClientAddress("127.0.0.1")
        .setMutation(MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()))
        .build();
  }

  @Test
  void callerCannotMintGatewayAuthorityFromWireContext() {
    var q =
        request().toBuilder().setContext(RequestContext.newBuilder().setContext(service())).build();
    StepVerifier.create(rpc.requestPasswordRecovery(Mono.just(q)))
        .expectErrorMatches(
            e ->
                e instanceof StatusRuntimeException s
                    && s.getStatus().getCode() == Status.Code.UNAUTHENTICATED)
        .verify();
    verifyNoInteractions(store);
  }

  @Test
  void onlyExactAnonymousGatewayRecoveryAuthorityCanRequest() throws Exception {
    var q = request();
    for (var claims :
        List.of(
            service().setServicePurpose("NOTIFICATION_DELIVERY").build(),
            service().setServiceIdentity("notification-service").build(),
            service().setTenantId(UUID.randomUUID().toString()).build(),
            service().setActorUserId(UUID.randomUUID().toString()).build(),
            service().clearScopes().addScopes("write").build(),
            service().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL).build()))
      denied(inbound(claims, () -> rpc.requestPasswordRecovery(Mono.just(q))));
    verifyNoInteractions(store);
    when(store.request(
            q.getEmail(),
            q.getClientAddress(),
            UUID.fromString(q.getMutation().getIdempotencyKey())))
        .thenReturn(Mono.empty());
    var result =
        inbound(service().build(), () -> rpc.requestPasswordRecovery(Mono.just(q))).block();
    assertTrue(result.getAccepted());
    assertEquals(60, result.getRetryAfterSeconds());
  }

  @Test
  void ownPasswordStateHasNoTargetAndRejectsPatServiceAndMissingSession() throws Exception {
    UUID user = UUID.randomUUID();
    var q = MyPasswordStateRequest.getDefaultInstance();
    var claims =
        TrustedTenantContext.newBuilder()
            .setActorUserId(user.toString())
            .setSessionId(UUID.randomUUID().toString())
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            .setAction("getMyPasswordState")
            .addScopes("account:read");
    when(store.passwordSet(user)).thenReturn(Mono.just(false));
    assertFalse(
        inbound(claims.build(), () -> rpc.getMyPasswordState(Mono.just(q)))
            .block()
            .getPasswordSet());
    for (var forged :
        List.of(
            claims.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT).build(),
            claims.clone().clearSessionId().build(),
            claims.clone().clearScopes().addScopes("tenants:select").build()))
      denied(inbound(forged, () -> rpc.getMyPasswordState(Mono.just(q))));
    verify(store, times(1)).passwordSet(user);
    verifyNoMoreInteractions(store);
  }

  @Test
  void prepareIsExclusiveToNotificationSenderAndPurpose() throws Exception {
    var q = PreparePrivateDeliveryRequest.getDefaultInstance();
    denied(
        inbound(
            service()
                .setAction("preparePrivateNotificationDelivery")
                .clearScopes()
                .addScopes("notifications:prepare")
                .build(),
            () -> source.prepare(Mono.just(q))));
    verifyNoInteractions(store);
    var allowed =
        service()
            .setIssuerService("notification-service")
            .setServiceIdentity("notification-service")
            .setServicePurpose("NOTIFICATION_DELIVERY")
            .setAction("preparePrivateNotificationDelivery")
            .clearScopes()
            .addScopes("notifications:prepare")
            .build();
    when(store.prepare(q)).thenReturn(Mono.just(PreparedPrivateDelivery.getDefaultInstance()));
    assertFalse(inbound(allowed, () -> source.prepare(Mono.just(q))).block().getActive());
  }

  @Test
  void completeUsesAuthenticatedGatewayAddressAndTokenProofRatherThanActor() throws Exception {
    UUID key = UUID.randomUUID();
    var q =
        CompletePasswordRecoveryRpcRequest.newBuilder()
            .setToken("owned-proof")
            .setNewPassword("OwnedPass1!")
            .setClientAddress("192.0.2.1")
            .setMutation(MutationOptions.newBuilder().setIdempotencyKey(key.toString()))
            .build();
    var c =
        service()
            .setAction("completePasswordRecovery")
            .clearScopes()
            .addScopes("recovery:complete")
            .build();
    when(store.complete("owned-proof", "OwnedPass1!", key, "192.0.2.1")).thenReturn(Mono.empty());
    assertNotNull(inbound(c, () -> rpc.completePasswordRecovery(Mono.just(q))).block());
    verify(store).complete("owned-proof", "OwnedPass1!", key, "192.0.2.1");
  }
}
