package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;

class ExternalRetentionAuthorityTest {
  private static final Set<String> OWNERS =
      Set.of("observability", "security-operations", "platform-operations");

  private String authorize(
      String issuer,
      String identity,
      String purpose,
      CredentialKind kind,
      String actor,
      Set<String> scopes) {
    var claims =
        TrustedTenantContext.newBuilder()
            .setServiceIdentity(identity)
            .setIssuerService(issuer)
            .setServicePurpose(purpose)
            .setCredentialKind(kind)
            .addAllScopes(scopes);
    if (actor != null) claims.setActorUserId(actor);
    var context =
        new VerifiedTenantContext(
            actor,
            null,
            "test",
            "processRetentionStep",
            scopes,
            RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return RpcContextBridge.install(
            RetentionAuthority.issuer("processRetentionStep", "retention:process", OWNERS), context)
        .block();
  }

  private void denied(Runnable call) {
    assertEquals(
        Status.Code.PERMISSION_DENIED,
        assertThrows(StatusRuntimeException.class, call::run).getStatus().getCode());
  }

  @Test
  void onlyExactOwnerAndPurposeCanDriveRetention() {
    for (String owner : OWNERS) {
      var role = CredentialKind.CREDENTIAL_KIND_SERVICE;
      var scope = Set.of("retention:process");
      assertEquals(owner, authorize(owner, owner, "RETENTION", role, null, scope));
      denied(() -> authorize(owner, "admin-service", "RETENTION", role, null, scope));
      denied(
          () ->
              authorize(
                  owner, owner, "RETENTION", role, null, Set.of("retention:process", "read")));
      denied(() -> authorize(owner, owner, "RESTORE", role, null, scope));
      denied(() -> authorize(owner, owner, "RETENTION", role, UUID.randomUUID().toString(), scope));
    }
  }

  @Test
  void ordinaryOrPrivilegedHumanCredentialsCannotSubstituteForWorkload() {
    for (var kind :
        Set.of(
            CredentialKind.CREDENTIAL_KIND_ADMIN_PAT,
            CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
            CredentialKind.CREDENTIAL_KIND_USER_PAT)) {
      denied(
          () ->
              authorize(
                  "platform-operations",
                  "platform-operations",
                  "RETENTION",
                  kind,
                  UUID.randomUUID().toString(),
                  Set.of("retention:process")));
    }
  }
}
