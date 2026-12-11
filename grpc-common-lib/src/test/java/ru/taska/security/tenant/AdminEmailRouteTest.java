package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.StatusRuntimeException;
import java.util.*;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.*;

class AdminEmailRouteTest {
  void validate(TrustedTenantContext.Builder c) {
    var context = RequestContext.newBuilder().setContext(c).build();
    RpcMessageClaims.validate(
        StartAdminEmailRequest.newBuilder()
            .setContext(context)
            .setUserId(UUID.randomUUID().toString())
            .build(),
        "ru.taska.b2b.v1.AdminEmailEnrollmentService/Start",
        context);
  }

  @Test
  void operatorRouteRequiresExactAuthorityShape() {
    var c =
        TrustedTenantContext.newBuilder()
            .setIssuerService("taska-operator")
            .setAudienceService("auth-service")
            .setAction("startAdminEmailEnrollment")
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setServiceIdentity("taska-operator")
            .setServicePurpose("ADMIN_EMAIL_RECOVERY")
            .addScopes("admin-email:recover");
    assertDoesNotThrow(() -> validate(c));
    for (var bad :
        List.of(
            c.clone().setIssuerService("api-gateway"),
            c.clone().setServicePurpose("ACCOUNT_RECOVERY"),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT),
            c.clone().setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH),
            c.clone().setTenantId(UUID.randomUUID().toString()),
            c.clone().setActorUserId(UUID.randomUUID().toString())))
      assertThrows(StatusRuntimeException.class, () -> validate(bad));
    String session = UUID.randomUUID().toString();
    var web =
        c.clone()
            .clearScopes()
            .addScopes("account:write")
            .clearServiceIdentity()
            .clearServicePurpose()
            .setIssuerService("api-gateway")
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
            .setActorUserId(UUID.randomUUID().toString())
            .setSessionId(session)
            .setCredentialId(session);
    assertDoesNotThrow(() -> validate(web));
    assertThrows(StatusRuntimeException.class, () -> validate(web.clone().clearSessionId()));
    assertThrows(
        StatusRuntimeException.class, () -> validate(web.clone().setIssuerService("auth-service")));
    assertThrows(
        StatusRuntimeException.class,
        () -> validate(web.clone().setServiceIdentity("taska-operator")));
    assertThrows(
        StatusRuntimeException.class,
        () -> validate(web.clone().setServicePurpose("ADMIN_EMAIL_RECOVERY")));
  }
}
