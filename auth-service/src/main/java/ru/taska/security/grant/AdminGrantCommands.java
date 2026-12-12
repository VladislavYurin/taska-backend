package ru.taska.security.grant;

import java.util.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;

final class AdminGrantCommands {
  private AdminGrantCommands() {}

  static DomainException fail(DomainStatus status, String reason) {
    return new DomainException(status, reason, Map.of("code", reason));
  }

  static DomainException invalid() {
    return fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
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
        || !scope.getUnknownFields().asMap().isEmpty()
        || name.isBlank()
        || name.length() > 100
        || name.codePoints().anyMatch(Character::isISOControl)
        || p.getExpiresInDays() < 1
        || p.getExpiresInDays() > 90
        || scope.getTenantIdsCount() > 1000) throw invalid();
    var ids = scope.getTenantIdsList().stream().map(AdminGrantCommands::id).sorted().toList();
    if (new HashSet<>(ids).size() != ids.size()) throw invalid();
    String kind =
        switch (p.getKind()) {
          case KIND_PAT -> "PAT";
          case KIND_OAUTH -> "OAUTH";
          default -> throw invalid();
        };
    String level =
        switch (p.getLevel()) {
          case LEVEL_READ -> "READ";
          case LEVEL_MODIFY -> "MODIFY";
          default -> throw invalid();
        };
    String type =
        switch (scope.getKind()) {
          case KIND_TENANT_SET -> "TENANT_SET";
          case KIND_PLATFORM -> "PLATFORM";
          default -> throw invalid();
        };
    if (type.equals("PLATFORM") != ids.isEmpty()
        || p.hasOauthClientId() != kind.equals("OAUTH")
        || p.hasOauthClientId()
            && (p.getOauthClientId().isBlank()
                || p.getOauthClientId().length() > 300
                || !p.getOauthClientId().equals(p.getOauthClientId().strip())
                || p.getOauthClientId().codePoints().anyMatch(Character::isISOControl))
        || p.getManageGlobalAccounts() && (!level.equals("MODIFY") || !type.equals("PLATFORM")))
      throw invalid();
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
