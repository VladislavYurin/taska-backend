package ru.taska.capability;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/**
 * Сохранённое доказательство не заменяет текущую авторизацию или проверку технического контекста.
 */
public final class TypeOperationAuthority {
  public static final String PURPOSE = "provisioning";
  public static final Set<String> SCOPES = Set.of("read", "write", "type:recover");

  private TypeOperationAuthority() {}

  public static boolean recovery(VerifiedTenantContext c) {
    var q = RpcContextBridge.details(c).getContext();
    return q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_SERVICE;
  }

  public static void requireRecovery(VerifiedTenantContext c) {
    var q = RpcContextBridge.details(c).getContext();
    if (!recovery(c)
        || !q.getServiceIdentity().equals("project-service")
        || !q.getServicePurpose().equals(PURPOSE)
        || !Set.of("project-service", "workflow-service", "issue-service")
            .contains(q.getIssuerService())
        || !c.scopes().containsAll(SCOPES)) throw denied();
  }

  public static void validate(SavedTypeOperationAuthority saved) {
    try {
      if (!canonical(saved.getActorUserId())
          || !canonical(saved.getTenantId())
          || !canonical(saved.getProjectId())
          || !canonical(saved.getOperationId())
          || Long.parseLong(saved.getActorAuthVersion()) < 1
          || Long.parseLong(saved.getMembershipVersion()) < 1
          || saved.getOperationFence() < 1
          || saved.hasGrantId() != saved.hasGrantGeneration()
          || saved.hasGrantGeneration() && Long.parseLong(saved.getGrantGeneration()) < 1
          || saved.hasGrantId()
              && !UUID.fromString(saved.getGrantId()).toString().equals(saved.getGrantId()))
        throw new IllegalArgumentException();
    } catch (IllegalArgumentException error) {
      throw new DomainException(DomainStatus.DATA_LOSS, "TYPE_OPERATION_PROOF_INVALID");
    }
  }

  /**
   * Вызывается после primary/ACL проверки; не позволяет новому grant унаследовать старый intent.
   */
  public static void requireOriginal(VerifiedTenantContext c, SavedTypeOperationAuthority saved) {
    requireTenant(c, saved);
    var q = RpcContextBridge.details(c).getContext();
    if (recovery(c)
        || !saved.getActorUserId().equals(c.actorId())
        || !saved.getActorAuthVersion().equals(q.getActorGeneration())
        || !saved.getMembershipVersion().equals(q.getMembershipGeneration())
        || !Objects.equals(
            saved.hasGrantId() ? saved.getGrantId() : null, q.hasGrantId() ? q.getGrantId() : null)
        || !Objects.equals(
            saved.hasGrantGeneration() ? saved.getGrantGeneration() : null,
            q.hasGrantGeneration() ? q.getGrantGeneration() : null)) throw denied();
  }

  public static void requireTenant(VerifiedTenantContext c, SavedTypeOperationAuthority saved) {
    validate(saved);
    if (!saved.getTenantId().equals(c.tenantId())) throw denied();
  }

  private static boolean canonical(String value) {
    UUID id = UUID.fromString(value);
    return id.toString().equals(value) && !id.equals(new UUID(0, 0));
  }

  private static DomainException denied() {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "ORIGINAL_TYPE_AUTHORITY_REQUIRED");
  }
}
