package ru.taska.tenant;

import static ru.taska.exception.DomainStatus.*;
import static ru.taska.tenant.TenantRegistryService.*;

import java.time.*;
import java.util.*;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@Service
final class TenantActivityReader {
  static final Set<String> KINDS =
      Set.of(
          "TENANT_CREATED",
          "TENANT_RENAMED",
          "TENANT_PAUSED",
          "TENANT_RESUMED",
          "TENANT_BLOCKED",
          "TENANT_UNBLOCKED",
          "OWNERSHIP_TRANSFERRED",
          "INVITATION_CREATED",
          "INVITATION_RESENT",
          "INVITATION_REVOKED",
          "INVITATION_ACCEPTED",
          "ROLE_CHANGED",
          "MEMBER_SUSPENDED",
          "MEMBER_REACTIVATED",
          "MEMBER_REMOVED",
          "MEMBER_LEFT");
  private final TenantTransactionExecutor tx;
  private final MembershipCursor cursor;

  TenantActivityReader(TenantTransactionExecutor tx, MembershipCursor cursor) {
    this.tx = tx;
    this.cursor = cursor;
  }

  // One statement validates the current membership and the authoritative retention version, even
  // when the page is empty. The window is applied before the keyset boundary and limit.
  private static final String PAGE =
      """
      WITH latest AS (
        SELECT v.version,v.value,v.value=d.default_value AS valid
        FROM taska.platform_configuration_versions v
        JOIN taska.platform_configuration_definitions d ON d.key=v.key
        WHERE v.key='RETENTION_POLICY' AND v.effective_at<=statement_timestamp()
        ORDER BY v.effective_at DESC,v.version DESC LIMIT 1
      ), policy AS (
        SELECT version,(rule->'duration'->>'value')::int AS years
        FROM latest CROSS JOIN LATERAL jsonb_array_elements(latest.value->'policies') AS policies(rule)
        WHERE valid AND rule->>'id'='PURPOSE_AUDIT' AND rule->>'anchor'='EVENT_AT'
          AND rule->'duration'->>'unit'='CALENDAR_YEARS' AND (rule->'duration'->>'value')::int>0
      ), access AS (
        SELECT t.id,t.lifecycle,m.status,m.version::text AS member_version,m.role,
          p.version AS policy_version,p.years,
          (:admin OR (m.status='ACTIVE' AND m.version::text=:generation
               AND (m.role='TENANT_ADMIN' OR t.owner_id=m.user_id))) AS permitted
        FROM taska.tenants t LEFT JOIN taska.tenant_memberships m
          ON t.id=m.tenant_id AND m.user_id=:user
        LEFT JOIN policy p ON true WHERE t.id=:tenant AND t.lifecycle<>'DELETED'
      )
      SELECT a.lifecycle,a.status,a.member_version,a.policy_version,a.permitted,x.*,
        actor.status='ACTIVE' AS active_actor, target.status='ACTIVE' AS active_target
      FROM access a LEFT JOIN LATERAL (
        SELECT e.id,e.created_at,e.actor_id,e.administrative,e.kind,e.target_id
        FROM taska.tenant_activity e
        WHERE a.permitted AND a.lifecycle='ACTIVE' AND e.tenant_id=a.id AND e.tenant_id=:tenant
          AND ((e.created_at AT TIME ZONE 'UTC')+make_interval(years => a.years)) >
              (statement_timestamp() AT TIME ZONE 'UTC')
          AND (:any_actor OR e.actor_id=:actor) AND e.kind=ANY(CAST(:kinds AS text[]))
          AND (:initial OR (e.created_at,e.id)<(:time,:after))
        ORDER BY e.created_at DESC,e.id DESC LIMIT :fetch
      ) x ON true
      LEFT JOIN taska.tenant_memberships actor ON actor.tenant_id=a.id AND actor.user_id=x.actor_id
      LEFT JOIN taska.tenant_memberships target ON target.tenant_id=a.id AND target.user_id=x.target_id
      ORDER BY x.created_at DESC,x.id DESC
      """;

  static DomainException invalid(String field) {
    return new DomainException(
        INVALID_ARGUMENT,
        "VALIDATION_FAILED",
        Map.of("code", "VALIDATION_FAILED", "field", field, "violation", "INVALID"));
  }

  Mono<TenantActivityPage> list(ListTenantActivityRpcRequest request) {
    return VerifiedTenantContext.current()
        .flatMap(
            v -> {
              var claims = RpcContextBridge.details(v).getContext();
              if (!"api-gateway".equals(claims.getIssuerService())
                  || !"tenant-service".equals(claims.getAudienceService())
                  || !"listTenantActivity".equals(v.action())
                  || !v.scopes().equals(Set.of("read"))
                  || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                  || !claims.hasSessionId()
                  || !claims.getSessionId().equals(claims.getCredentialId())
                  || claims.hasGrantId()
                  || claims.hasGrantGeneration()
                  || claims.getManageGlobalAccounts())
                return Mono.error(fail(PERMISSION_DENIED, "SCOPE_DENIED"));
              if (!request.getTenantId().equals(v.tenantId()))
                return Mono.error(fail(PERMISSION_DENIED, "TENANT_MISMATCH"));
              UUID tenant = uuid(v.tenantId()), user = uuid(v.actorId());
              boolean admin = AdministrativeAccess.selectedWeb(claims);
              if (!admin
                  && (!claims.hasMembershipGeneration()
                      || claims.hasAdministrativeScope()
                      || claims.hasAdministrativeLevel()))
                return Mono.error(fail(PERMISSION_DENIED, "SCOPE_DENIED"));
              int limit = request.getPage().getLimit() == 0 ? 50 : request.getPage().getLimit();
              if (limit < 1 || limit > 100) return Mono.error(invalid("limit"));
              var kinds = new TreeSet<>(request.getKindsList());
              if (kinds.size() != request.getKindsCount() || !KINDS.containsAll(kinds))
                return Mono.error(invalid("kind"));
              UUID actor = request.hasActorUserId() ? uuid(request.getActorUserId()) : user;
              var binding =
                  HexFormat.of()
                      .formatHex(
                          digest(
                              "tenant-activity-v1",
                              tenant.toString(),
                              user.toString(),
                              claims.getSessionId(),
                              claims.getActorGeneration(),
                              claims.getMembershipGeneration(),
                              Boolean.toString(admin),
                              Integer.toString(limit),
                              request.getActorUserId(),
                              String.join(",", kinds)));
              cursor.requireConfigured();
              MembershipCursor.Position pos;
              try {
                pos =
                    request.getPage().hasCursor()
                        ? cursor.decode(request.getPage().getCursor(), binding)
                        : null;
              } catch (DomainException invalid) {
                return Mono.error(invalid("cursor"));
              }
              return tx.execute(
                  db ->
                      db.sql(PAGE)
                          .bind("admin", admin)
                          .bind("generation", claims.getMembershipGeneration())
                          .bind("tenant", tenant)
                          .bind("user", user)
                          .bind("actor", actor)
                          .bind("any_actor", !request.hasActorUserId())
                          .bind("kinds", (kinds.isEmpty() ? KINDS : kinds).toArray(String[]::new))
                          .bind("initial", pos == null)
                          .bind("time", pos == null ? Instant.EPOCH : pos.joinedAt())
                          .bind("after", pos == null ? user : pos.userId())
                          .bind("fetch", limit + 1)
                          .fetch()
                          .all()
                          .collectList()
                          .map(rows -> page(rows, binding, pos, tenant, claims, admin, limit)));
            });
  }

  private TenantActivityPage page(
      List<Map<String, Object>> rows,
      String binding,
      MembershipCursor.Position pos,
      UUID tenant,
      TrustedTenantContext claims,
      boolean admin,
      int limit) {
    if (rows.isEmpty()) throw fail(NOT_FOUND, "TENANT_NOT_FOUND");
    var h = rows.getFirst();
    if (!admin
        && (!"ACTIVE".equals(h.get("status"))
            || !claims.getMembershipGeneration().equals(h.get("member_version"))))
      throw fail(PERMISSION_DENIED, "MEMBERSHIP_INACTIVE");
    if (!Boolean.TRUE.equals(h.get("permitted"))) throw fail(PERMISSION_DENIED, "SCOPE_DENIED");
    if (!"ACTIVE".equals(h.get("lifecycle"))) throw fail(ABORTED, "INVALID_STATE");
    if (h.get("policy_version") == null) throw fail(UNAVAILABLE, "POLICY_NOT_CONFIGURED");
    long version = (long) h.get("policy_version");
    if (pos != null && pos.generation() != version) throw invalid("cursor");
    var out = TenantActivityPage.newBuilder();
    var active = new LinkedHashSet<String>();
    for (var row : rows.subList(0, Math.min(limit, rows.size()))) {
      if (row.get("id") == null) break;
      String kind = (String) row.get("kind"),
          actor = row.get("actor_id").toString(),
          target = row.get("target_id").toString();
      String type =
          kind.startsWith("TENANT_")
              ? "TENANT"
              : kind.startsWith("INVITATION_") ? "INVITATION" : "MEMBER";
      out.addItems(
          TenantActivity.newBuilder()
              .setId(row.get("id").toString())
              .setTenantId(tenant.toString())
              .setCreatedAt(((OffsetDateTime) row.get("created_at")).toInstant().toString())
              .setActorUserId(actor)
              .setPlatformAdmin(Boolean.TRUE.equals(row.get("administrative")))
              .setKind(kind)
              .setTargetType(type)
              .setTargetId(target));
      if (Boolean.TRUE.equals(row.get("active_actor"))) active.add(actor);
      if (type.equals("MEMBER") && Boolean.TRUE.equals(row.get("active_target")))
        active.add(target);
    }
    out.addAllActiveUserIds(active);
    if (rows.size() > limit) {
      var last = rows.get(limit - 1);
      out.setNextCursor(
          cursor.encode(
              binding,
              version,
              ((OffsetDateTime) last.get("created_at")).toInstant(),
              (UUID) last.get("id")));
    }
    return out.build();
  }
}
