package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Сохранённое доказательство не даёт новому grant или техническому actor прав пользователя. */
class TypeOperationAuthorityTest {
  private final String actor = UUID.randomUUID().toString(), grant = UUID.randomUUID().toString();
  private final String tenant = UUID.randomUUID().toString();

  private SavedTypeOperationAuthority proof() {
    return SavedTypeOperationAuthority.newBuilder()
        .setActorUserId(actor)
        .setTenantId(tenant)
        .setProjectId(UUID.randomUUID().toString())
        .setOperationId(UUID.randomUUID().toString())
        .setGrantId(grant)
        .setActorAuthVersion("3")
        .setMembershipVersion("5")
        .setOperationFence(7)
        .setGrantGeneration("11")
        .build();
  }

  private TrustedTenantContext.Builder human() {
    return TrustedTenantContext.newBuilder()
        .setActorUserId(actor)
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_USER_PAT)
        .setActorGeneration("3")
        .setMembershipGeneration("5")
        .setGrantId(grant)
        .setGrantGeneration("11");
  }

  private VerifiedTenantContext context(TrustedTenantContext.Builder value) {
    var claims = value.build();
    return new VerifiedTenantContext(
        claims.getActorUserId(),
        tenant,
        "request",
        "action",
        Set.copyOf(claims.getScopesList()),
        RequestContext.newBuilder().setContext(claims).build().toByteArray());
  }

  @Test
  void originalGrantMustKeepAllSavedGenerations() {
    assertDoesNotThrow(() -> TypeOperationAuthority.requireOriginal(context(human()), proof()));
    for (var changed :
        List.of(
            human().setActorUserId(UUID.randomUUID().toString()),
            human().setGrantId(UUID.randomUUID().toString()),
            human().setActorGeneration("4"),
            human().setMembershipGeneration("6"),
            human().setGrantGeneration("12"),
            human().clearGrantGeneration())) {
      var error =
          assertThrows(
              DomainException.class,
              () -> TypeOperationAuthority.requireOriginal(context(changed), proof()));
      assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
    }
  }

  @Test
  void incompleteSavedAuthorityFailsClosed() {
    for (var changed :
        List.of(
            proof().toBuilder().clearActorUserId(),
            proof().toBuilder().clearTenantId(),
            proof().toBuilder().clearProjectId(),
            proof().toBuilder().clearOperationId(),
            proof().toBuilder().clearGrantGeneration(),
            proof().toBuilder().clearGrantId(),
            proof().toBuilder().setActorAuthVersion("0"),
            proof().toBuilder().setMembershipVersion("0"),
            proof().toBuilder().setOperationFence(0))) {
      assertEquals(
          DomainStatus.DATA_LOSS,
          assertThrows(
                  DomainException.class, () -> TypeOperationAuthority.validate(changed.build()))
              .getStatus());
    }
  }

  @Test
  void originalProofCannotCrossTenant() {
    var changed = proof().toBuilder().setTenantId(UUID.randomUUID().toString()).build();
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        assertThrows(
                DomainException.class,
                () -> TypeOperationAuthority.requireOriginal(context(human()), changed))
            .getStatus());
  }

  @Test
  void recoveryRequiresBoundIdentityPurposeIssuerAndScopes() {
    var technical =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setServiceIdentity("project-service")
            .setServicePurpose(TypeOperationAuthority.PURPOSE)
            .setIssuerService("workflow-service")
            .addAllScopes(TypeOperationAuthority.SCOPES);
    assertDoesNotThrow(() -> TypeOperationAuthority.requireRecovery(context(technical)));
    assertEquals(
        DomainStatus.PERMISSION_DENIED,
        assertThrows(
                DomainException.class,
                () -> TypeOperationAuthority.requireOriginal(context(technical), proof()))
            .getStatus());
    for (var changed :
        List.of(
            technical.clone().setServiceIdentity("workflow-service"),
            technical.clone().setServicePurpose("other"),
            technical.clone().setIssuerService("api-gateway"),
            technical.clone().clearScopes())) {
      assertEquals(
          DomainStatus.PERMISSION_DENIED,
          assertThrows(
                  DomainException.class,
                  () -> TypeOperationAuthority.requireRecovery(context(changed)))
              .getStatus());
    }
  }
}
