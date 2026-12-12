package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.admin.v1.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.common.v1.Header;

class AdminAuditAccessTest {
  @Test
  void auditActorIsAFilterWhileRetryActorIsTheVerifiedCaller() {
    String actor = UUID.randomUUID().toString(), session = UUID.randomUUID().toString();
    var c = TrustedTenantContext.newBuilder().setIssuerService("api-gateway").setAudienceService("admin-service")
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL).setCredentialId(session).setSessionId(session)
        .setActorUserId(actor).setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM))
        .addScopes("read").setAction("listAuditEntries");
    var ctx = RequestContext.newBuilder().setContext(c).setHeader(Header.newBuilder().setRequestId("test"));
    var query = ListAuditEntriesRequest.newBuilder().setHeader(ctx.getHeader());
    assertDoesNotThrow(() -> RpcMessageClaims.validate(query.build(), AdminAuditAccess.LIST, ctx.build()));
    query.setBody(ListAuditEntriesRequestBody.newBuilder().setActorUserId(UUID.randomUUID().toString()));
    assertDoesNotThrow(() -> RpcMessageClaims.validate(query.build(), AdminAuditAccess.LIST, ctx.build()));
    var retry = RetryOutboxEventRequest.newBuilder().setHeader(ctx.getHeader());
    var body = RetryOutboxEventRequestBody.newBuilder().setServiceKey("auth").setActorUserId(actor);
    retry.setBody(body);
    ctx.setContext(c.setAction("retryOutboxEvent").clearScopes().addScopes("write"));
    assertThrows(io.grpc.StatusRuntimeException.class, () ->
        RpcMessageClaims.validate(retry.build(), AdminAuditAccess.RETRY, ctx.build()));
    ctx.setContext(c.setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY));
    assertDoesNotThrow(() -> RpcMessageClaims.validate(retry.build(), AdminAuditAccess.RETRY, ctx.build()));
    retry.setBody(body.setActorUserId(UUID.randomUUID().toString()));
    assertThrows(io.grpc.StatusRuntimeException.class, () ->
        RpcMessageClaims.validate(retry.build(), AdminAuditAccess.RETRY, ctx.build()));
    retry.setBody(body.setActorUserId(actor).setServiceKey("project"));
    assertThrows(io.grpc.StatusRuntimeException.class, () ->
        RpcMessageClaims.validate(retry.build(), AdminAuditAccess.RETRY, ctx.build()));
  }

  @Test
  void readOnlyAdministrativeGrantAndOrdinaryCredentialCannotRetry() {
    String target = UUID.randomUUID().toString();
    var c = TrustedTenantContext.newBuilder().setActorUserId(UUID.randomUUID().toString())
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT)
        .setGrantId(UUID.randomUUID().toString()).setGrantGeneration("1").addScopes("write")
        .setCredentialId(UUID.randomUUID().toString()).setTenantId(target)
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET).addTenantIds(target))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ);
    assertFalse(AdminAuditAccess.retry(c.build(), "issue"));
    assertTrue(AdminAuditAccess.retry(c.setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_MODIFY).build(), "issue"));
    assertFalse(AdminAuditAccess.retry(c.setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT).build(), "issue"));
  }
}
