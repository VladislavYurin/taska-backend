package ru.taska.security.oauth;

import static ru.taska.security.oauth.OAuthIntrospectionClient.invalid;

import com.google.protobuf.Timestamp;
import java.time.*;
import java.util.*;
import org.apache.commons.codec.digest.DigestUtils;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.oauth.v1.TenantOAuthGrantBinding;
import ru.taska.api.b2b.v1.*;
import ru.taska.api.common.v1.*;
import ru.taska.exception.*;
import ru.taska.security.tenant.AdminIntegrationAccess;

/** One uncached authority for management consent, gateway ingress, MCP and RPC verification. */
@Component
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
public final class AdminGrantAuthority {
  private final DatabaseClient db;
  private final OAuthIntrospectionClient introspection;

  public AdminGrantAuthority(DatabaseClient db, OAuthIntrospectionClient introspection) {
    this.db = db;
    this.introspection = introspection;
  }

  private static final String GRANT =
      """
      SELECT g.id,g.user_id,g.version,u.auth_version,g.scope_type,g.access_level,d.oauth_client_id,
        'ACCOUNT_ADMIN'=ANY(g.permissions) AS accounts,
        ARRAY(SELECT tenant_id FROM taska.integration_grant_tenants t WHERE t.grant_id=g.id ORDER BY tenant_id) AS tenants
      """;
  private static final String SOURCE =
      """
       FROM taska.integration_grants g JOIN taska.users u ON g.user_id=u.id
         JOIN taska.admin_integration_details d ON d.grant_id=g.id AND d.issued_auth_version=u.auth_version
      """;
  private static final String ACTIVE =
      """
       WHERE g.kind='ADMIN' AND g.revoked_at IS NULL AND g.expires_at>clock_timestamp()
         AND u.status='ACTIVE' AND u.global_role='GLOBAL_ADMIN'
         AND ((g.scope_type='TENANT_SET')=EXISTS(SELECT 1 FROM taska.integration_grant_tenants t WHERE t.grant_id=g.id))
      """;
  private static final String CREDENTIAL =
      """
        ,p.scopes,p.id AS credential,LEAST(p.expires_at,g.expires_at) AS expiry
      """;
  private static final String VALID =
      """
       AND p.user_id=g.user_id AND p.revoked_at IS NULL AND p.expires_at>clock_timestamp()
      """;
  private static final String PAT =
      GRANT
          + CREDENTIAL
          + SOURCE
          + " JOIN taska.personal_access_tokens p ON p.integration_grant_id=g.id "
          + ACTIVE
          + VALID
          + " AND d.kind='PAT' ";
  private static final String OAUTH =
      GRANT
          + CREDENTIAL
          + ",p.authorization_id "
          + SOURCE
          + " JOIN taska.admin_oauth_credentials p ON p.integration_grant_id=g.id AND"
          + " p.grant_version=g.version "
          + ACTIVE
          + VALID
          + " AND d.kind='OAUTH' ";

  private static List<String> maximum(Map<String, Object> row) {
    if (!"MODIFY".equals(row.get("access_level"))) return List.of("read");
    if (Boolean.TRUE.equals(row.get("accounts")) && "PLATFORM".equals(row.get("scope_type")))
      return List.of("read", "write", "accounts:manage");
    return List.of("read", "write");
  }

  private static TrustedTenantContext binding(Map<String, Object> row) {
    var scopes = List.of((String[]) row.get("scopes"));
    if (!maximum(row).containsAll(scopes)
        || !scopes.contains("read")
        || scopes.contains("accounts:manage") && !scopes.contains("write")) throw invalid();
    var scope =
        AdminScope.newBuilder()
            .setKind(AdminScope.KindValue.valueOf("KIND_" + row.get("scope_type")));
    for (var tenant : (UUID[]) row.get("tenants")) scope.addTenantIds(tenant.toString());
    return TrustedTenantContext.newBuilder()
        .setCredentialKind(
            row.get("oauth_client_id") == null
                ? CredentialKind.CREDENTIAL_KIND_ADMIN_PAT
                : CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH)
        .setActorUserId(row.get("user_id").toString())
        .setActorGeneration(row.get("auth_version").toString())
        .setCredentialId(row.get("credential").toString())
        .setGrantId(row.get("id").toString())
        .setGrantGeneration(row.get("version").toString())
        .setAdministrativeScope(scope)
        .setAdministrativeLevel(
            scopes.contains("write")
                ? AdminGrant.LevelValue.LEVEL_MODIFY
                : AdminGrant.LevelValue.LEVEL_READ)
        .setManageGlobalAccounts(scopes.contains("accounts:manage"))
        .addAllScopes(scopes)
        .build();
  }

  private Mono<Map<String, Object>> patRow(String secret) {
    if (secret == null || !secret.matches("tsk_pat_[a-zA-Z0-9_-]{43}")) return Mono.empty();
    return db.sql(PAT + " AND p.token_hash=:hash")
        .bind("hash", DigestUtils.sha256Hex(secret))
        .fetch()
        .one();
  }

  public Mono<TrustedTenantContext> pat(String secret) {
    return patRow(secret).map(AdminGrantAuthority::binding);
  }

  /** MCP only receives bearer admission facts. The gateway still authenticates the original PAT. */
  public Mono<UserContext> mcpPat(String secret) {
    return patRow(secret)
        .map(
            row -> {
              var c = binding(row);
              return UserContext.newBuilder()
                  .setUserId(c.getActorUserId())
                  .setTokenId(c.getCredentialId())
                  .setTokenKind(AccessTokenKind.ACCESS_TOKEN_KIND_PAT)
                  .setStatus(UserStatus.USER_STATUS_ACTIVE)
                  .setTokenExpiresAt(
                      Timestamp.newBuilder()
                          .setSeconds(((OffsetDateTime) row.get("expiry")).toEpochSecond()))
                  .addAllScopes(c.getScopesList())
                  .build();
            });
  }

  /** Authorization server authenticates this RPC and binds the posted state to actor and client. */
  Mono<TenantOAuthGrantBinding> consent(
      UUID grant, UUID actor, String client, String state, boolean claim, Long generation) {
    if (generation == null && (state == null || !state.matches("[A-Za-z0-9_.~=-]{1,256}")))
      return Mono.error(invalid());
    String linked =
        "EXISTS(SELECT 1 FROM taska.admin_oauth_approvals a WHERE a.grant_id=g.id AND"
            + " a.grant_version=g.version)";
    var q =
        db.sql(
                GRANT
                    + SOURCE
                    + ACTIVE
                    + """
                    AND d.kind='OAUTH' AND g.id=:id AND g.user_id=:actor AND d.oauth_client_id=:client AND
                    """
                    + (generation == null
                        ? "NOT " + linked
                        : "g.version=:generation AND " + linked))
            .bind("id", grant)
            .bind("actor", actor)
            .bind("client", client);
    if (generation != null) q = q.bind("generation", generation);
    return q.fetch()
        .one()
        .flatMap(
            row -> {
              var version = (Long) row.get("version");
              var result =
                  TenantOAuthGrantBinding.newBuilder()
                      .setGrantId(grant.toString())
                      .setAdministrative(true)
                      .setGrantGeneration(version.toString())
                      .addAllScopes(maximum(row))
                      .build();
              if (!claim) return Mono.just(result);
              return db.sql(
                      """
                      INSERT INTO taska.admin_oauth_approvals(grant_id,grant_version,state_hash)
                        SELECT id,version,:hash FROM taska.integration_grants WHERE id=:id AND version=:version
                        AND revoked_at IS NULL AND expires_at>clock_timestamp() ON CONFLICT DO NOTHING
                      """)
                  .bind("id", grant)
                  .bind("version", version)
                  .bind("hash", DigestUtils.sha256(state))
                  .fetch()
                  .rowsUpdated()
                  .flatMap(n -> n == 1 ? Mono.just(result) : Mono.error(invalid()));
            });
  }

  private static boolean sameOAuth(Map<String, Object> row, OAuthGrantIdentity info) {
    return info.tenant() == null
        && row.get("user_id").equals(info.subject())
        && row.get("credential").equals(info.tokenId())
        && row.get("authorization_id").equals(info.grantId())
        && row.get("oauth_client_id").equals(info.clientId())
        && row.get("id").equals(info.integrationGrant())
        && row.get("version").equals(info.grantVersion())
        && Set.of((String[]) row.get("scopes")).equals(Set.copyOf(info.scopes()))
        && info.expiresAt().isAfter(Instant.now())
        && info.expiresAt().getEpochSecond()
            >= ((OffsetDateTime) row.get("expiry")).toEpochSecond();
  }

  Mono<TrustedTenantContext> oauth(OAuthGrantIdentity info) {
    if (info.integrationGrant() == null
        || info.tenant() != null
        || info.clientId() == null
        || info.grantVersion() == null) return Mono.error(invalid());
    // Persist identifiers only. Revocation of the current JTI is checked at OAuth on every RPC.
    return db.sql(
            """
            INSERT INTO taska.admin_oauth_credentials(id,authorization_id,user_id,integration_grant_id,grant_version,scopes,expires_at)
            SELECT :token,:authorization,:user,g.id,g.version,:scopes,:expires
              FROM taska.integration_grants g JOIN taska.admin_integration_details d ON d.grant_id=g.id
              JOIN taska.admin_oauth_approvals a ON a.grant_id=g.id AND a.grant_version=g.version
              WHERE g.user_id=:user AND g.id=:id AND g.version=:version AND g.revoked_at IS NULL
                AND d.kind='OAUTH' AND d.oauth_client_id=:client ON CONFLICT DO NOTHING
            """)
        .bind("token", info.tokenId())
        .bind("authorization", info.grantId())
        .bind("user", info.subject())
        .bind("id", info.integrationGrant())
        .bind("client", info.clientId())
        .bind("version", info.grantVersion())
        .bind("scopes", info.scopes().toArray(String[]::new))
        .bind("expires", info.expiresAt())
        .fetch()
        .rowsUpdated()
        .then(db.sql(OAUTH + " AND p.id=:token").bind("token", info.tokenId()).fetch().one())
        .filter(row -> sameOAuth(row, info))
        .map(AdminGrantAuthority::binding)
        .switchIfEmpty(Mono.error(invalid()));
  }

  public Mono<Boolean> authorize(RequestContext request, String rpc) {
    var c = request.getContext();
    String channel = request.getHeader().getActionChannel();
    if (!("MCP".equals(channel)
        || "API_TOKEN".equals(channel)
            && c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_PAT))
      return Mono.just(false);
    return verify(c)
        .flatMap(
            facts -> {
              if ("gatewayRequest".equals(rpc)) return Mono.just(true);
              return db.sql(
                      """
                      INSERT INTO taska.admin_grant_audit(actor_id,grant_id,grant_version,channel,assertion_id,tenant_id,action)
                      VALUES(:actor,:grant,:version,:channel,:assertion,NULLIF(:tenant,'')::uuid,:action)
                      ON CONFLICT(assertion_id) DO NOTHING
                      """)
                  .bind("actor", UUID.fromString(c.getActorUserId()))
                  .bind("grant", UUID.fromString(c.getGrantId()))
                  .bind("version", Long.parseLong(c.getGrantGeneration()))
                  .bind("channel", channel)
                  .bind("assertion", UUID.fromString(c.getAssertionId()))
                  .bind("tenant", c.getTenantId())
                  .bind("action", c.getAction())
                  .fetch()
                  .rowsUpdated()
                  .thenReturn(true);
            })
        .defaultIfEmpty(false);
  }

  public Mono<RpcActorFacts> verify(TrustedTenantContext c) {
    boolean oauth = c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH;
    if (!AdminIntegrationAccess.integration(c)
        || c.hasSessionId()
        || c.hasMembershipGeneration()
        || !c.hasGrantId()
        || !c.hasGrantGeneration()
        || c.getScopesCount() == 0) return Mono.empty();
    return db.sql((oauth ? OAUTH : PAT) + " AND p.id=:credential")
        .bind("credential", UUID.fromString(c.getCredentialId()))
        .fetch()
        .one()
        .flatMap(
            row ->
                oauth
                    ? introspection
                        .validateParent(row.get("authorization_id").toString(), c.getCredentialId())
                        .filter(info -> sameOAuth(row, info))
                        .map(info -> row)
                    : Mono.just(row))
        .flatMap(
            row -> {
              var actual = binding(row);
              if (c.hasTenantId()) actual = AdminIntegrationAccess.select(actual, c.getTenantId());
              else if (actual.getAdministrativeScope().getKind()
                  != AdminScope.KindValue.KIND_PLATFORM) return Mono.empty();
              if (!actual.getActorUserId().equals(c.getActorUserId())
                  || !actual.getActorGeneration().equals(c.getActorGeneration())
                  || !actual.getGrantId().equals(c.getGrantId())
                  || !actual.getGrantGeneration().equals(c.getGrantGeneration())
                  || !actual.getCredentialId().equals(c.getCredentialId())
                  || actual.getCredentialKind() != c.getCredentialKind()
                  || !actual.getAdministrativeScope().equals(c.getAdministrativeScope())
                  || actual.getAdministrativeLevel() != c.getAdministrativeLevel()
                  || actual.getManageGlobalAccounts() != c.getManageGlobalAccounts()
                  || !actual.getScopesList().containsAll(c.getScopesList())
                  || Set.copyOf(c.getScopesList()).size() != c.getScopesCount())
                return Mono.empty();
              var expiry = ((OffsetDateTime) row.get("expiry")).toInstant();
              var assertion = Instant.parse(c.getExpiresAt());
              var projection =
                  AdminGrant.newBuilder()
                      .setId(actual.getGrantId())
                      .setVersion(actual.getGrantGeneration())
                      .setActorUserId(actual.getActorUserId())
                      .setLevel(actual.getAdministrativeLevel())
                      .setManageGlobalAccounts(actual.getManageGlobalAccounts())
                      .setScope(actual.getAdministrativeScope())
                      .setKind(
                          oauth ? AdminGrant.KindValue.KIND_OAUTH : AdminGrant.KindValue.KIND_PAT)
                      .setExpiresAt(expiry.toString());
              return Mono.just(
                  RpcActorFacts.newBuilder()
                      .setAdministrativeGrant(projection)
                      .setActorUserId(c.getActorUserId())
                      .setActorGeneration(c.getActorGeneration())
                      .setCredentialId(c.getCredentialId())
                      .setGlobalAdmin(true)
                      .setWebMfa(false)
                      .addAllScopes(c.getScopesList())
                      .setExpiresAt((expiry.isBefore(assertion) ? expiry : assertion).toString())
                      .build());
            });
  }
}
