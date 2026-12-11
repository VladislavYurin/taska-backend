package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.account.*;

class AdminEmailBoundaryTest {
  final AdminEmailStore store = mock(AdminEmailStore.class);
  final AdminEmailRpc rpc = new AdminEmailRpc(store);
  final AccountEmailChangeBoundaryTest fixture = new AccountEmailChangeBoundaryTest();

  @Test
  void operatorRequiresExactIdentityActionPurposeAndScope() throws Exception {
    UUID target = UUID.randomUUID(), key = UUID.randomUUID();
    var q =
        StartAdminEmailRequest.newBuilder()
            .setUserId(target.toString())
            .setNewEmail("new@example.invalid")
            .setReason("CASE-481")
            .setMutation(MutationOptions.newBuilder().setIdempotencyKey(key.toString()))
            .build();
    var c =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("taska-operator")
            .setServiceIdentity("taska-operator")
            .setServicePurpose("ADMIN_EMAIL_RECOVERY")
            .setAction("startAdminEmailEnrollment")
            .addScopes("admin-email:recover");
    for (var bad :
        List.of(
            c.clone().setIssuerService("api-gateway").build(),
            c.clone().setServiceIdentity("auth-service").build(),
            c.clone().setServicePurpose("ACCOUNT_RECOVERY").build(),
            c.clone().setActorUserId(target.toString()).build(),
            c.clone().setTenantId(UUID.randomUUID().toString()).build(),
            c.clone().addScopes("account:write").build(),
            c.clone().setAction("confirmAdminEmailEnrollment").build(),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT).build())) {
      var e =
          assertThrows(
              StatusRuntimeException.class,
              () -> fixture.inbound(bad, () -> rpc.start(Mono.just(q))).block());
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
    var a = new AdminEmailStore.Authority("service:taska-operator", null, null);
    when(store.start(a, target, q.getNewEmail(), q.getReason(), key))
        .thenReturn(Mono.just(EmailChangeChallenge.getDefaultInstance()));
    assertNotNull(fixture.inbound(c.build(), () -> rpc.start(Mono.just(q))).block());
    verify(store).start(a, target, q.getNewEmail(), q.getReason(), key);
  }

  @Test
  void webAuthorityNeedsExactScopeAndActionBeforeStore() throws Exception {
    UUID actor = UUID.randomUUID(),
        session = UUID.randomUUID(),
        target = UUID.randomUUID(),
        key = UUID.randomUUID();
    var q =
        StartAdminEmailRequest.newBuilder()
            .setUserId(target.toString())
            .setNewEmail("new@example.invalid")
            .setReason("CASE-481")
            .setMutation(MutationOptions.newBuilder().setIdempotencyKey(key.toString()))
            .build();
    var c =
        TrustedTenantContext.newBuilder()
            .setActorUserId(actor.toString())
            .setSessionId(session.toString())
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            .setAction("startAdminEmailEnrollment")
            .addScopes("admin-email:recover");
    for (var bad :
        List.of(
            c.clone().clearScopes().addScopes("account:write").build(),
            c.clone().setAction("confirmAdminEmailEnrollment").build(),
            c.clone().clearSessionId().build(),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT).build())) {
      assertThrows(
          StatusRuntimeException.class,
          () -> fixture.inbound(bad, () -> rpc.start(Mono.just(q))).block());
    }
    verifyNoInteractions(store);
    var a = new AdminEmailStore.Authority("user:" + actor, actor, session);
    when(store.start(a, target, q.getNewEmail(), q.getReason(), key))
        .thenReturn(Mono.just(EmailChangeChallenge.getDefaultInstance()));
    assertNotNull(fixture.inbound(c.build(), () -> rpc.start(Mono.just(q))).block());
  }
}
