package ru.taska.security.grant;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ru.taska.api.b2b.v1.AdminGrantRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

final class AdminGrantCommands {
  private AdminGrantCommands() {}

  static DomainException fail(DomainStatus status, String reason) {
    return new DomainException(status, reason, Map.of("code", reason));
  }

  static DomainException invalid() {
    return fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  static DomainException invalid(String field) {
    return new DomainException(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED",
        Map.of("code", "VALIDATION_FAILED", "field", field));
  }

  static DomainException denied() {
    return fail(DomainStatus.PERMISSION_DENIED, "ADMIN_GRANT_REQUIRED");
  }

  static UUID id(String raw) {
    try {
      UUID id = UUID.fromString(raw);
      if (id.toString().equals(raw)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw invalid();
  }

  static long version(String raw) {
    try {
      long n = Long.parseLong(raw);
      if (n > 0 && Long.toString(n).equals(raw)) return n;
    } catch (NumberFormatException ignored) {
    }
    throw invalid();
  }

  record Actor(UUID id, UUID session, long generation) {}

  static Actor actor(TrustedTenantContext c, String action) {
    if (!"api-gateway".equals(c.getIssuerService())
        || !"auth-service".equals(c.getAudienceService())
        || !action.equals(c.getAction())
        || c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
        || !c.hasSessionId()
        || !c.getSessionId().equals(c.getCredentialId())
        || c.hasGrantId()
        || c.hasGrantGeneration()
        || c.hasAdministrativeScope()
        || c.hasAdministrativeLevel()
        || c.getManageGlobalAccounts()
        || c.hasTenantId()
        || c.hasMembershipGeneration()
        || !c.getScopesList()
            .equals(
                List.of(
                    action.equals("listAdminIntegrationGrants")
                        ? "account:read"
                        : "account:write"))) throw denied();
    return new Actor(id(c.getActorUserId()), id(c.getSessionId()), version(c.getActorGeneration()));
  }

  record Grant(
      String name,
      String kind,
      String scope,
      String level,
      List<UUID> tenants,
      boolean accounts,
      String client,
      long days) {
    String[] permissions() {
      return accounts ? new String[] {"ACCOUNT_ADMIN"} : new String[] {};
    }

    String[] scopes() {
      return accounts
          ? new String[] {"read", "write", "accounts:manage"}
          : level.equals("MODIFY") ? new String[] {"read", "write"} : new String[] {"read"};
    }
  }

  static Grant checked(AdminGrantRequest p) {
    String name = p.getName().strip();
    var scope = p.getScope();
    if (!p.getUnknownFields().asMap().isEmpty()
        || !scope.getUnknownFields().asMap().isEmpty()) throw invalid();
    if (name.isBlank()
        || name.length() > 100
        || name.codePoints().anyMatch(Character::isISOControl)) throw invalid("name");
    if (p.getExpiresInDays() < 1 || p.getExpiresInDays() > 90) throw invalid("expiresInDays");
    if (scope.getTenantIdsCount() > 1000) throw invalid("scope.tenantIds");
    List<UUID> ids;
    try {
      ids = scope.getTenantIdsList().stream().map(AdminGrantCommands::id).sorted().toList();
    } catch (DomainException invalidId) {
      throw invalid("scope.tenantIds");
    }
    if (new HashSet<>(ids).size() != ids.size()) throw invalid("scope.tenantIds");
    String kind =
        switch (p.getKind()) {
          case KIND_PAT -> "PAT";
          case KIND_OAUTH -> "OAUTH";
          default -> throw invalid("kind");
        };
    String level =
        switch (p.getLevel()) {
          case LEVEL_READ -> "READ";
          case LEVEL_MODIFY -> "MODIFY";
          default -> throw invalid("level");
        };
    String type =
        switch (scope.getKind()) {
          case KIND_TENANT_SET -> "TENANT_SET";
          case KIND_PLATFORM -> "PLATFORM";
          default -> throw invalid("scope.kind");
        };
    if (type.equals("PLATFORM") != ids.isEmpty()) throw invalid("scope.tenantIds");
    if (kind.equals("OAUTH") && !p.hasOauthClientId())
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED",
          Map.of("code", "VALIDATION_FAILED", "field", "oauthClientId", "violation", "REQUIRED"));
    if (p.hasOauthClientId() != kind.equals("OAUTH")
        || p.hasOauthClientId()
            && (p.getOauthClientId().isBlank()
                || p.getOauthClientId().length() > 300
                || !p.getOauthClientId().equals(p.getOauthClientId().strip())
                || p.getOauthClientId().codePoints().anyMatch(Character::isISOControl)))
      throw invalid("oauthClientId");
    if (p.getManageGlobalAccounts() && (!level.equals("MODIFY") || !type.equals("PLATFORM")))
      throw invalid("manageGlobalAccounts");
    return new Grant(
        name,
        kind,
        type,
        level,
        ids,
        p.getManageGlobalAccounts(),
        p.getOauthClientId(),
        p.getExpiresInDays());
  }
}
