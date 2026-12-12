package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.Test;
import ru.taska.api.auth.profile.v1.ConfirmAdminAvatarUploadRequest;
import ru.taska.api.auth.profile.v1.CreateAdminAvatarUploadUrlRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileRequestBody;
import ru.taska.api.auth.profile.v1.ProfileServiceGrpc;
import ru.taska.api.auth.profile.v1.UpdateMyProfileRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.common.v1.Header;

/** Подписанный actor и scopes проверяются независимо от gateway и строки глобальной роли. */
class ProfileMessageClaimsTest {
  private final String actor = UUID.randomUUID().toString();
  private final Header header = Header.newBuilder().setRequestId(UUID.randomUUID().toString()).build();

  RequestContext context(CredentialKind kind, String action, String scope) {
    return RequestContext.newBuilder().setHeader(header).setContext(TrustedTenantContext.newBuilder()
        .setActorUserId(actor).setCredentialKind(kind).setAudienceService("auth-service")
        .setAction(action).addScopes(scope)).build();
  }

  @Test
  void integrationsReadOwnProfileButCannotWriteWithTheSameScope() {
    for (var kind : List.of(CredentialKind.CREDENTIAL_KIND_USER_PAT, CredentialKind.CREDENTIAL_KIND_USER_OAUTH)) {
      var read = GetUserProfileRequest.newBuilder().setHeader(header)
          .setBody(GetUserProfileRequestBody.newBuilder().setUserId(actor)).build();
      assertDoesNotThrow(() -> RpcMessageClaims.validate(read,
          ProfileServiceGrpc.getGetUserProfileMethod().getFullMethodName(), context(kind,"getUserProfile","read")));
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(read.toBuilder()
          .setBody(read.getBody().toBuilder().setUserId(UUID.randomUUID().toString())).build(),
          ProfileServiceGrpc.getGetUserProfileMethod().getFullMethodName(), context(kind,"getUserProfile","read")));
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(read,
          ProfileServiceGrpc.getGetUserProfileMethod().getFullMethodName(), context(kind,"getUserProfile","write")));
      var error = assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(
          UpdateMyProfileRequest.newBuilder().setHeader(header).setActorUserId(actor).setDisplayName("Name").build(),
          ProfileServiceGrpc.getUpdateMyProfileMethod().getFullMethodName(), context(kind,"updateMyProfile","write")));
      assertEquals("SESSION_REQUIRED", GrpcErrorDetails.decode(error.getTrailers()).get("reason"));
    }
  }

  @Test
  void webGlobalUsesAccountScopeAndTenantSessionCannotRenameAnotherActor() {
    var write = UpdateMyProfileRequest.newBuilder().setHeader(header).setActorUserId(actor).setDisplayName("Name").build();
    String rpc = ProfileServiceGrpc.getUpdateMyProfileMethod().getFullMethodName();
    assertDoesNotThrow(() -> RpcMessageClaims.validate(write,rpc,
        context(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,"updateMyProfile","account:write")));
    assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(write,rpc,
        context(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,"updateMyProfile","account:read")));
    assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(
        write.toBuilder().setActorUserId(UUID.randomUUID().toString()).build(),rpc,
        context(CredentialKind.CREDENTIAL_KIND_WEB_TENANT,"updateMyProfile","write")));
  }

  @Test
  void adminAvatarRequiresGlobalWebCredentialAndBindsTheActorSeparatelyFromTheTarget() {
    String target = UUID.randomUUID().toString();
    String session = UUID.randomUUID().toString();
    var create = CreateAdminAvatarUploadUrlRequest.newBuilder()
        .setHeader(header).setActorUserId(actor).setTargetAccountId(target).build();
    var confirm = ConfirmAdminAvatarUploadRequest.newBuilder()
        .setHeader(header).setActorUserId(actor).setTargetAccountId(target).build();
    String createRpc = ProfileServiceGrpc.getCreateAdminAvatarUploadUrlMethod().getFullMethodName();
    String confirmRpc = ProfileServiceGrpc.getConfirmAdminAvatarUploadMethod().getFullMethodName();
    var createContext = context(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL, "createAdminAvatarUploadUrl", "account:write")
        .toBuilder();
    createContext.getContextBuilder().setSessionId(session).setCredentialId(session);
    var confirmContext = createContext.clone();
    confirmContext.getContextBuilder().setAction("confirmAdminAvatarUpload");
    assertDoesNotThrow(() -> RpcMessageClaims.validate(create, createRpc, createContext.build()));
    assertDoesNotThrow(() -> RpcMessageClaims.validate(confirm, confirmRpc, confirmContext.build()));
    assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(
        confirm.toBuilder().setActorUserId(target).build(), confirmRpc, confirmContext.build()));
    for (String extra : List.of("tenants:select", "account:read", "account:write")) {
      var wide = createContext.clone();
      wide.getContextBuilder().addScopes(extra);
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(create, createRpc, wide.build()));
      wide.getContextBuilder().setAction("confirmAdminAvatarUpload");
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(confirm, confirmRpc, wide.build()));
    }
    var integrationClaims = confirmContext.clone();
    integrationClaims.getContextBuilder().setManageGlobalAccounts(true);
    assertThrows(StatusRuntimeException.class,
        () -> RpcMessageClaims.validate(confirm, confirmRpc, integrationClaims.build()));

    for (var kind : List.of(CredentialKind.CREDENTIAL_KIND_WEB_TENANT, CredentialKind.CREDENTIAL_KIND_USER_PAT,
        CredentialKind.CREDENTIAL_KIND_USER_OAUTH, CredentialKind.CREDENTIAL_KIND_ADMIN_PAT,
        CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)) {
      var wrongCredential = createContext.clone();
      wrongCredential.getContextBuilder().setCredentialKind(kind);
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(create, createRpc, wrongCredential.build()));
      wrongCredential.getContextBuilder().setAction("confirmAdminAvatarUpload");
      assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(confirm, confirmRpc, wrongCredential.build()));
    }
    confirmContext.getContextBuilder().setScopes(0, "account:read");
    assertThrows(StatusRuntimeException.class, () -> RpcMessageClaims.validate(confirm, confirmRpc, confirmContext.build()));
  }
}
