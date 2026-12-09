package ru.taska.tenant;

import jakarta.validation.Validator;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CreateTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Invitation;
import ru.taska.api.b2b.v1.InvitationPage;
import ru.taska.api.b2b.v1.ListTenantInvitationsRpcRequest;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Атомарный выпуск и постраничное чтение приглашений компании. */
final class TenantInvitations {
  interface Sources {
    Mono<Optional<UUID>> account(UUID tenant, String email);
    Mono<Set<UUID>> projects(UUID tenant, List<UUID> projectIds);
  }

  private record Address(@NotBlank @Email @Size(max = 254) String value) {}
  private record Actor(UUID tenant, UUID user, long version) {}
  private record Draft(String email, String role, List<ProjectGrant> grants, byte[] requestHash) {}

  private static final String INVITATION_FIELDS = """
      i.id, i.tenant_id, i.email_canonical, i.inviter_id, i.member_role, i.issued_at, i.expires_at,
      ARRAY(SELECT g.project_id::text || ':' || g.project_role FROM taska.invitation_project_grants g
            WHERE g.tenant_id=i.tenant_id AND g.invitation_id=i.id ORDER BY g.project_id) AS grants
      """;
  private static final String ITEMS = "SELECT " + INVITATION_FIELDS + """
      , i.version, CASE WHEN i.state='PENDING' AND i.expires_at<=clock_timestamp() THEN 'EXPIRED'
                       WHEN i.state='PENDING' AND NOT EXISTS (
                           SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id
                             AND m.user_id=i.inviter_id AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
                             AND m.version=i.inviter_version) THEN 'REVOKED'
                       ELSE i.state END AS effective_state,
          (SELECT max(d.sent_at) FROM taska.invitation_private_dispatch d
           WHERE d.tenant_id=i.tenant_id AND d.invitation_id=i.id AND d.sent_at IS NOT NULL) AS last_sent_at
      FROM taska.tenant_invitations i
      """;

  private final TenantTransactionExecutor tx;
  private final SeatQuotaStore seats;
  private final Sources sources;
  private final MembershipCursor cursors;
  private final InvitationTokens tokens;
  private final Validator validator;
  private final Clock clock;

  TenantInvitations(TenantTransactionExecutor tx, SeatQuotaStore seats, Sources sources,
      MembershipCursor cursors, InvitationTokens tokens, Validator validator, Clock clock) {
    this.tx = tx;
    this.seats = seats;
    this.sources = sources;
    this.cursors = cursors;
    this.tokens = tokens;
    this.validator = validator;
    this.clock = clock;
  }

  Mono<Invitation> create(CreateTenantInvitationRpcRequest request) {
    return actor(request.getTenantId(), "createTenantInvitation", "write").flatMap(actor -> {
      UUID key = TenantRegistryService.uuid(request.getMutation().getIdempotencyKey());
      Draft draft = validate(request);
      return tx.execute(db -> admin(db, actor, false).then(replay(db, actor, key, draft)))
          .switchIfEmpty(Mono.defer(() ->
              checkSources(actor.tenant(), draft).flatMap(recipient ->
                  seats.admitInvitation(actor.tenant(), (db, reserve) -> {
                    var newInvitation = admin(db, actor, true)
                        .then(ensureNotMember(db, actor.tenant(), recipient))
                        .then(prepareAddress(db, actor.tenant(), draft.email()))
                        .then(PlatformFlags.lockAdmissionConfiguration(db))
                        .then(invitationTtl(db))
                        .flatMap(ttl -> insert(db, actor, key, draft, ttl, reserve));
                    return admin(db, actor, false).then(replay(db, actor, key, draft))
                        .switchIfEmpty(newInvitation);
                  }))));
    });
  }

  Mono<InvitationPage> list(ListTenantInvitationsRpcRequest request) {
    return actor(request.getTenantId(), "listTenantInvitations", "read").flatMap(actor -> {
      int limit = request.getPage().getLimit() == 0 ? 50 : request.getPage().getLimit();
      if (limit < 1 || limit > 100) return Mono.error(invalid());
      String binding = "invitations/v1:" + actor.tenant() + ":" + actor.user() + ":" + actor.version();
      var after = request.getPage().hasCursor() ? cursors.decode(request.getPage().getCursor(), binding) : null;
      var issued = after == null ? Instant.EPOCH : after.joinedAt();
      var id = after == null ? new UUID(0, 0) : after.userId();
      return tx.execute(db -> admin(db, actor, false).then(db.sql(ITEMS + """
              WHERE i.tenant_id=:tenant AND (:initial OR (i.issued_at,i.id)<(:issued,:id))
              ORDER BY i.issued_at DESC,i.id DESC LIMIT :limit
              """).bind("tenant", actor.tenant()).bind("initial", after == null)
          .bind("issued", offset(issued)).bind("id", id).bind("limit", limit + 1)
          .fetch().all().map(TenantInvitations::view).collectList()).map(items -> {
        var page = InvitationPage.newBuilder().addAllItems(items.subList(0, Math.min(limit, items.size())));
        if (items.size() > limit) {
          var last = items.get(limit - 1);
          page.setNextCursor(cursors.encode(binding, actor.version(), Instant.parse(last.getIssuedAt()),
              UUID.fromString(last.getId())));
        }
        return page.build();
      }));
    });
  }

  private Mono<Actor> actor(String tenantId, String action, String scope) {
    UUID tenant = TenantRegistryService.uuid(tenantId);
    return VerifiedTenantContext.current().map(context -> {
      var claims = RpcContextBridge.details(context).getContext();
      if (!tenantId.equals(context.tenantId()) || !action.equals(context.action())
          || !context.scopes().contains(scope) || context.actorId() == null
          || !claims.hasMembershipGeneration()
          || !Set.of(CredentialKind.CREDENTIAL_KIND_WEB_TENANT, CredentialKind.CREDENTIAL_KIND_USER_PAT,
              CredentialKind.CREDENTIAL_KIND_USER_OAUTH).contains(claims.getCredentialKind()))
        throw failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED", "INVITATION_ADMIN_REQUIRED");
      return new Actor(tenant, UUID.fromString(context.actorId()), Long.parseLong(claims.getMembershipGeneration()));
    });
  }

  private Mono<Void> admin(DatabaseClient db, Actor actor, boolean writing) {
    return db.sql("SELECT t.lifecycle,m.status,m.role,m.version," + TenantRestrictions.SELECT + " " + """
          FROM taska.tenants t JOIN taska.tenant_memberships m ON m.tenant_id=t.id AND m.user_id=:user
          WHERE t.id=:tenant
          """).bind("tenant", actor.tenant()).bind("user", actor.user()).fetch().one()
        .switchIfEmpty(Mono.error(failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED",
            "INVITATION_ADMIN_REQUIRED")))
        .doOnNext(row -> {
          if (!"ACTIVE".equals(row.get("status")) || !"TENANT_ADMIN".equals(row.get("role"))
              || actor.version() != ((Number) row.get("version")).longValue())
            throw failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED", "INVITATION_ADMIN_REQUIRED");
          if (writing && !"ACTIVE".equals(row.get("lifecycle")))
            throw failure(DomainStatus.ABORTED, "INVALID_STATE", "TENANT_INACTIVE");
          if (writing && !TenantRestrictions.codes(row.get("independent_restrictions")).isEmpty())
            throw failure(DomainStatus.PERMISSION_DENIED, "READ_ONLY", "TENANT_RESTRICTED");
        }).then();
  }

  private Draft validate(CreateTenantInvitationRpcRequest request) {
    var payload = request.getPayload();
    String email = payload.getEmail().strip().toLowerCase(Locale.ROOT);
    if (!validator.validate(new Address(email)).isEmpty()) throw invalid();
    String role = switch (payload.getRole()) {
      case ROLE_MEMBER -> "MEMBER";
      case ROLE_TENANT_ADMIN -> "TENANT_ADMIN";
      default -> throw invalid();
    };
    if (payload.getProjectGrantsCount() > 100) throw invalid();
    Set<String> seen = new HashSet<>();
    List<ProjectGrant> grants = payload.getProjectGrantsList().stream()
        .peek(grant -> {
          TenantRegistryService.uuid(grant.getProjectId());
          if (!seen.add(grant.getProjectId()) || !Set.of(ProjectGrant.RoleValue.ROLE_ADMIN,
              ProjectGrant.RoleValue.ROLE_MEMBER, ProjectGrant.RoleValue.ROLE_VIEWER).contains(grant.getRole()))
            throw invalid();
        }).sorted(Comparator.comparing(ProjectGrant::getProjectId)).toList();
    String roles = grants.stream().map(g -> g.getProjectId() + ":" + g.getRole().name())
        .collect(Collectors.joining(","));
    return new Draft(email, role, grants, TenantRegistryService.digest("invitation/v1", email, role, roles));
  }

  private Mono<Optional<UUID>> checkSources(UUID tenant, Draft draft) {
    var ids = draft.grants().stream().map(g -> UUID.fromString(g.getProjectId())).toList();
    Mono<Set<UUID>> valid = ids.isEmpty() ? Mono.just(Set.of()) : sources.projects(tenant, ids);
    return Mono.zip(sources.account(tenant, draft.email()), valid).map(checked -> {
      if (!checked.getT2().equals(Set.copyOf(ids)))
        throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Выбранный проект недоступен",
            Map.of("code", "VALIDATION_FAILED", "field", "projectGrants.projectId",
                "reason", "INVITATION_PROJECT_UNAVAILABLE"));
      return checked.getT1();
    }).switchIfEmpty(Mono.error(failure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE", "INVITATION_SOURCE")));
  }

  private Mono<Void> ensureNotMember(DatabaseClient db, UUID tenant, Optional<UUID> account) {
    if (account.isEmpty()) return Mono.empty();
    return db.sql("""
            SELECT 1 FROM taska.tenant_memberships WHERE tenant_id=:tenant AND user_id=:user
              AND status IN ('ACTIVE','SUSPENDED')
            """).bind("tenant", tenant).bind("user", account.get()).fetch().one()
        .flatMap(row -> Mono.<Void>error(failure(DomainStatus.ABORTED, "INVALID_STATE", "MEMBER_ALREADY_EXISTS")));
  }

  private Mono<Invitation> replay(DatabaseClient db, Actor actor, UUID key, Draft draft) {
    return db.sql("SELECT " + INVITATION_FIELDS + """
        , 'PENDING' AS effective_state, 1::bigint AS version, i.request_hash
        FROM taska.tenant_invitations i
        WHERE i.tenant_id=:tenant AND i.inviter_id=:actor AND i.operation_id=:key
        """)
        .bind("tenant", actor.tenant()).bind("actor", actor.user()).bind("key", key)
        .fetch().one().map(row -> {
          if (!MessageDigest.isEqual(bytes(row.get("request_hash")), draft.requestHash()))
            throw failure(DomainStatus.ABORTED, "IDEMPOTENCY_CONFLICT", "IDEMPOTENCY_CONFLICT");
          return view(row);
        });
  }

  private Mono<Void> prepareAddress(DatabaseClient db, UUID tenant, String email) {
    return db.sql("""
            WITH obsolete AS (
              UPDATE taska.tenant_invitations i SET state=CASE WHEN expires_at<=clock_timestamp()
                  THEN 'EXPIRED' ELSE 'REVOKED' END,version=version+1
              WHERE i.tenant_id=:tenant AND i.email_canonical=:email AND i.state='PENDING'
                AND EXISTS (SELECT 1 FROM taska.quota_reservations seat
                    WHERE seat.tenant_id=i.tenant_id AND seat.id=i.reservation_id
                      AND seat.resource='SEAT' AND seat.resource_id=i.id
                      AND seat.state IN ('ACTIVE','EXPIRED','RELEASED'))
                AND (i.expires_at<=clock_timestamp() OR NOT EXISTS (
                     SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id
                       AND m.user_id=i.inviter_id AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
                       AND m.version=i.inviter_version))
              RETURNING id, reservation_id, state
            )
            UPDATE taska.quota_reservations r SET state=CASE WHEN o.state='EXPIRED' THEN 'EXPIRED' ELSE 'RELEASED' END,
              fence=r.fence+1,version=r.version+1,released_at=clock_timestamp()
              FROM obsolete o WHERE r.tenant_id=:tenant AND r.id=o.reservation_id
                AND r.resource='SEAT' AND r.resource_id=o.id AND r.state='ACTIVE'
            """).bind("tenant", tenant).bind("email", email).fetch().rowsUpdated()
        .then(db.sql("""
            SELECT 1 FROM taska.tenant_invitations WHERE tenant_id=:tenant AND email_canonical=:email
              AND state='PENDING'
            """).bind("tenant", tenant).bind("email", email).fetch().one()
            .flatMap(row -> Mono.<Void>error(failure(DomainStatus.ABORTED, "INVALID_STATE",
                "INVITATION_ALREADY_PENDING"))));
  }

  private Mono<Long> invitationTtl(DatabaseClient db) {
    return db.sql("""
            SELECT d.key,coalesce(v.value,d.default_value)::text AS current
            FROM taska.platform_configuration_definitions d LEFT JOIN LATERAL (
                SELECT value FROM taska.platform_configuration_versions WHERE key=d.key
                  AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1
            ) v ON true WHERE d.key IN ('INVITATIONS','INVITATION_TTL_SECONDS')
            """).fetch().all().collectMap(row -> row.get("key").toString(), row -> row.get("current").toString())
        .map(row -> {
          if ("false".equals(row.get("INVITATIONS")))
            throw failure(DomainStatus.PERMISSION_DENIED, "CAPABILITY_DISABLED", "INVITATIONS");
          if (!"true".equals(row.get("INVITATIONS")) || row.get("INVITATION_TTL_SECONDS") == null)
            throw failure(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED", "INVITATIONS");
          return Long.parseLong(row.get("INVITATION_TTL_SECONDS"));
        });
  }

  private Mono<Invitation> insert(DatabaseClient db, Actor actor, UUID key, Draft draft, long ttl,
      SeatQuotaStore.InvitationReservation reserve) {
    UUID invite = UUID.randomUUID(), ref = UUID.randomUUID(), event = UUID.randomUUID();
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    Instant expires = now.plusSeconds(ttl);
    byte[] tokenHash = InvitationTokens.hash(tokens.token(actor.tenant(), invite, ref));
    return reserve.reserve(invite, expires).flatMap(seat ->
        db.sql("""
                INSERT INTO taska.tenant_invitations
                  (id,tenant_id,email_canonical,inviter_id,inviter_version,member_role,token_hash,secret_ref,
                   operation_id,request_hash,reservation_id,state,issued_at,expires_at)
                VALUES (:id,:tenant,:email,:actor,:version,:role,:token,:ref,:key,:hash,:seat,'PENDING',:now,:expires)
                """).bind("id", invite).bind("tenant", actor.tenant()).bind("email", draft.email())
            .bind("actor", actor.user()).bind("version", actor.version()).bind("role", draft.role())
            .bind("token", tokenHash).bind("ref", ref).bind("key", key).bind("hash", draft.requestHash())
            .bind("seat", seat.id()).bind("now", offset(now)).bind("expires", offset(expires)).fetch().rowsUpdated())
        .onErrorMap(DomainException.class, error ->
            "QUOTA_EXCEEDED".equals(error.getDetails().get("reason"))
                ? new DomainException(DomainStatus.FAILED_PRECONDITION,
                    error.getMessage(), error.getDetails())
                : error)
        .thenMany(Flux.fromIterable(draft.grants()).concatMap(g -> db.sql("""
                INSERT INTO taska.invitation_project_grants(tenant_id,invitation_id,project_id,project_role)
                VALUES (:tenant,:id,:project,:role)
                """).bind("tenant", actor.tenant()).bind("id", invite).bind("project", UUID.fromString(g.getProjectId()))
            .bind("role", g.getRole().name().substring("ROLE_".length())).fetch().rowsUpdated()))
        .then(db.sql("""
            INSERT INTO taska.invitation_private_dispatch(event_id,tenant_id,invitation_id,secret_ref,expires_at,next_attempt_at)
            VALUES(:event,:tenant,:id,:ref,:expires,:now)
            """).bind("event", event).bind("tenant", actor.tenant()).bind("id", invite).bind("ref", ref)
            .bind("expires", offset(expires)).bind("now", offset(now)).fetch().rowsUpdated())
        .then(replay(db, actor, key, draft));
  }

  private static Invitation view(Map<String, Object> row) {
    var result = Invitation.newBuilder().setId(row.get("id").toString()).setTenantId(row.get("tenant_id").toString())
        .setEmail(row.get("email_canonical").toString()).setCreatedBy(row.get("inviter_id").toString())
        .setRole(Invitation.RoleValue.valueOf("ROLE_" + row.get("member_role")))
        .setState(Invitation.StateValue.valueOf("STATE_" + row.get("effective_state")))
        .setVersion(row.get("version").toString())
        .setIssuedAt(((OffsetDateTime) row.get("issued_at")).toInstant().toString())
        .setExpiresAt(((OffsetDateTime) row.get("expires_at")).toInstant().toString());
    if (row.get("last_sent_at") instanceof OffsetDateTime sent) result.setLastSentAt(sent.toInstant().toString());
    for (String value : (String[]) row.get("grants")) {
      String[] parts = value.split(":", 2);
      result.addProjectGrants(ProjectGrant.newBuilder().setProjectId(parts[0])
          .setRole(ProjectGrant.RoleValue.valueOf("ROLE_" + parts[1])));
    }
    return result.build();
  }

  private static byte[] bytes(Object value) {
    if (value instanceof byte[] data) return data;
    var buffer = ((ByteBuffer) value).duplicate();
    byte[] data = new byte[buffer.remaining()];
    buffer.get(data);
    return data;
  }

  private static OffsetDateTime offset(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  private static DomainException invalid() {
    return failure(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED", "INVITATION_INPUT");
  }

  static DomainException failure(DomainStatus status, String code, String reason) {
    return new DomainException(status, "Операция с приглашением отклонена", Map.of("code", code, "reason", reason));
  }
}
