package ru.taska.tenant;

import com.google.protobuf.InvalidProtocolBufferException;
import jakarta.validation.Validator;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumSet;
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
import ru.taska.api.b2b.v1.MutateTenantInvitationRpcRequest;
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
  private record Actor(UUID tenant, UUID user, long version, boolean administrative) {}
  private record Draft(String email, String role, List<ProjectGrant> grants, byte[] requestHash) {}
  private record Mutation(Actor actor, UUID invitation, String action, String key, byte[] hash,
                          Long version) {}
  private record Current(Invitation invitation, Instant lastSend) {}

  private static final String RESEND = "resendTenantInvitation";
  private static final String REVOKE = "revokeTenantInvitation";
  private static final Duration RESEND_COOLDOWN = Duration.ofSeconds(60);

  private static final String INVITATION_FIELDS = """
      i.id, i.tenant_id, i.request_hash, i.email_canonical, i.inviter_id, i.member_role, i.issued_at, i.expires_at,
      ARRAY(SELECT g.project_id::text || ':' || g.project_role FROM taska.invitation_project_grants g
            WHERE g.tenant_id=i.tenant_id AND g.invitation_id=i.id ORDER BY g.project_id) AS grants
      """;
  private static final String ITEMS = "SELECT " + INVITATION_FIELDS + """
          , i.version, CASE WHEN i.state='PENDING' AND i.expires_at<=statement_timestamp() THEN 'EXPIRED'
                           WHEN i.state='PENDING' AND (taska.account_admission_closed(i.inviter_id)
                             OR (NOT i.administrative_inviter AND NOT EXISTS (
                               SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id
                                 AND m.user_id=i.inviter_id AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
                                 AND m.version=i.inviter_version))) THEN 'REVOKED'
                           ELSE i.state END AS effective_state,
              (SELECT max(d.sent_at) FROM taska.invitation_private_dispatch d
               WHERE d.tenant_id=i.tenant_id AND d.invitation_id=i.id AND d.sent_at IS NOT NULL) AS last_sent_at,
              coalesce(i.last_resend_at,i.issued_at) AS last_send
          FROM taska.tenant_invitations i
          """;

  private final TenantTransactionExecutor tx;
  private final SeatQuotaStore seats;
  private final Sources sources;
  private final MembershipCursor cursors;
  private final InvitationTokens tokens;
  private final Validator validator;
  private final Clock clock;
  private final AdministrativeInviters inviters;

  TenantInvitations(TenantTransactionExecutor tx, SeatQuotaStore seats, Sources sources,
      MembershipCursor cursors, InvitationTokens tokens, Validator validator, Clock clock,
      AdministrativeInviters inviters) {
    this.inviters = inviters;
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
                  seats.admitInvitation(actor.tenant(),
                                              actor.administrative(), (db, reserve) -> {
                    var newInvitation = admin(db, actor, true)
                        .then(ensureNotMember(db, actor.tenant(), recipient))
                        .then(prepareAddress(db, actor.tenant(), draft.email()))
                        .then(PlatformFlags.lockAdmissionConfiguration(db))
                        .then(invitationTtl(db, actor))
                        .flatMap(ttl -> insert(db, actor, key, draft, ttl, reserve));
                    return admin(db, actor, false).then(replay(db, actor, key, draft))
                        .switchIfEmpty(newInvitation);
                  }))));
    });
  }

  Mono<Invitation> resend(MutateTenantInvitationRpcRequest request) {
    return mutate(request, RESEND);
  }

  Mono<Invitation> revoke(MutateTenantInvitationRpcRequest request) {
    return mutate(request, REVOKE);
  }

  private Mono<Invitation> mutate(MutateTenantInvitationRpcRequest request, String action) {
    return actor(request.getTenantId(), action, "write")
        .flatMap(actor -> seats.commandGuard()
            .snapshot(actor.tenant(), actor.administrative() || REVOKE.equals(action))
            .map(snapshot -> reactor.util.function.Tuples.of(actor, snapshot)))
        .flatMap(input -> {
      var actor = input.getT1();
      UUID invitation = TenantRegistryService.uuid(request.getInvitationId());
      String key = TenantRegistryService.uuid(request.getMutation().getIdempotencyKey()).toString();
      Long version = REVOKE.equals(action) ? expectedVersion(request) : null;
      var command = new Mutation(actor, invitation, action, key,
          TenantRegistryService.digest(action, invitation.toString(), String.valueOf(version),
              Boolean.toString(actor.administrative())), version);
      Mono<Void> checkSender = RESEND.equals(action)
          ? tx.execute(db -> admin(db, actor, false))
              .then(inviters.current(actor.tenant(), invitation))
              .flatMap(current -> current ? Mono.empty() : Mono.error(
                  failure(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND", "INVITATION_REVOKED")))
          : Mono.empty();
      return checkSender.then(tx.execute(db -> seats.lock(db, actor.tenant())
          .then(admin(db, actor, false))
          .then(readMutation(db, command))
          .switchIfEmpty(Mono.defer(() -> seats.commandGuard()
              .check(db, actor.tenant(), REVOKE.equals(action)
                      ? ru.taska.capability.Action.INVITATION_REVOKE
                      : ru.taska.capability.Action.INVITATION_RESEND,
                  actor.administrative(), REVOKE.equals(action) ? null : input.getT2())
              .then(current(db, command))
              .flatMap(current -> command.version() == null
                  ? rotate(db, command, current) : revoke(db, command, current.invitation()))
              .flatMap(result -> saveMutation(db, command, result))))));
    });
  }

  private static long expectedVersion(MutateTenantInvitationRpcRequest request) {
    if (!request.getMutation().hasExpectedVersion()) {
      throw failure(DomainStatus.FAILED_PRECONDITION, "VERSION_CONFLICT", "VERSION_REQUIRED");
    }
    String version = request.getMutation().getExpectedVersion();
    try {
      long value = Long.parseLong(version);
      if (value <= 0 || !Long.toString(value).equals(version)) throw invalid();
      return value;
    } catch (NumberFormatException error) {
      throw invalid();
    }
  }

  private static Mono<Current> current(DatabaseClient db, Mutation command) {
    return db.sql(ITEMS + " WHERE i.tenant_id=:tenant AND i.id=:invite")
        .bind("tenant", command.actor().tenant()).bind("invite", command.invitation()).fetch().one()
        .map(row -> new Current(view(row), ((OffsetDateTime) row.get("last_send")).toInstant()))
        .switchIfEmpty(Mono.error(failure(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND", "INVITATION_NOT_FOUND")));
  }

  private Mono<Invitation> rotate(DatabaseClient db, Mutation command, Current current) {
    return admin(db, command.actor(), true)
        .then(PlatformFlags.lockAdmissionConfiguration(db))
        .then(invitationTtl(db, command.actor()))
        .then(Mono.defer(() -> {
          requirePending(current.invitation());
          Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
          Instant next = current.lastSend().plus(RESEND_COOLDOWN);
          if (now.isBefore(next)) {
            long seconds = Duration.between(now, next).plusNanos(999_999_999).toSeconds();
            return Mono.error(new DomainException(DomainStatus.RESOURCE_EXHAUSTED,
                "Please wait before resending the invitation", Map.of(
                    "code", "RATE_LIMITED", "retryAfterSeconds", Long.toString(seconds))));
          }
          UUID tenant = command.actor().tenant(), ref = UUID.randomUUID();
          byte[] hash = InvitationTokens.hash(tokens.token(tenant, command.invitation(), ref));
          return db.sql("""
                          UPDATE taska.tenant_invitations SET token_hash=:hash,secret_ref=:ref,
                              last_resend_at=:now,version=version+1
                          WHERE tenant_id=:tenant AND id=:invite AND state='PENDING' AND expires_at>clock_timestamp()
                          """).bind("tenant", tenant).bind("invite", command.invitation())
              .bind("hash", hash).bind("ref", ref).bind("now", offset(now)).fetch().rowsUpdated()
              .flatMap(rows -> rows == 1 ? Mono.empty()
                  : Mono.error(failure(DomainStatus.FAILED_PRECONDITION, "INVITATION_EXPIRED", "INVITATION_EXPIRED")))
              .then(db.sql("""
                                  UPDATE taska.invitation_private_dispatch SET delivery_finished_at=clock_timestamp()
                                  WHERE tenant_id=:tenant AND invitation_id=:invite AND delivery_finished_at IS NULL
                                  """).bind("tenant", tenant).bind("invite", command.invitation()).fetch().rowsUpdated())
              .then(ActivityWriter.append(db,tenant,command.actor().user(),command.actor().administrative(),
                  "INVITATION_RESENT",command.invitation()))
              .then(enqueue(db, tenant, command.invitation(), ref,
                  Instant.parse(current.invitation().getExpiresAt()), now))
              .then(current(db, command).map(Current::invitation));
        }));
  }

  private Mono<Invitation> revoke(DatabaseClient db, Mutation command, Invitation current) {
    if (Long.parseLong(current.getVersion()) != command.version()) {
      return Mono.error(failure(DomainStatus.ABORTED, "VERSION_CONFLICT", "VERSION_CONFLICT"));
    }
    if (current.getState() == Invitation.StateValue.STATE_ACCEPTED) {
      return Mono.error(failure(DomainStatus.ABORTED, "INVALID_STATE", "INVITATION_ACCEPTED"));
    }
    return PendingInvitations.revoke(db, command.actor().tenant(), command.invitation())
        .flatMap(closed -> closed == 0 ? Mono.empty()
            : seats.reconcileMemberships(db, command.actor().tenant())
                .then(current(db,command))
                .flatMap(updated -> updated.invitation().getState()==Invitation.StateValue.STATE_REVOKED
                    ? ActivityWriter.append(db,command.actor().tenant(),command.actor().user(),
                        command.actor().administrative(),"INVITATION_REVOKED",command.invitation())
                    : Mono.empty()))
        .then(current(db, command).map(Current::invitation));
  }

  private static void requirePending(Invitation invitation) {
    switch (invitation.getState()) {
      case STATE_PENDING -> {}
      case STATE_EXPIRED -> throw failure(DomainStatus.FAILED_PRECONDITION,
          "INVITATION_EXPIRED", "INVITATION_EXPIRED");
      case STATE_REVOKED -> throw failure(DomainStatus.NOT_FOUND,
          "RESOURCE_NOT_FOUND", "INVITATION_REVOKED");
      default -> throw failure(DomainStatus.ABORTED, "INVALID_STATE", "INVITATION_ACCEPTED");
    }
  }

  private static Mono<Invitation> readMutation(DatabaseClient db, Mutation command) {
    return db.sql("""
            SELECT request_hash,response->>'invitation' AS result FROM taska.idempotency_records
            WHERE tenant_id=:tenant AND actor_id=:actor AND operation_code=:action AND key=:key
            """).bind("tenant", command.actor().tenant()).bind("actor", command.actor().user())
        .bind("action", command.action()).bind("key", command.key()).fetch().one().map(row -> {
          if (!MessageDigest.isEqual(bytes(row.get("request_hash")), command.hash())) {
            throw failure(DomainStatus.ABORTED, "IDEMPOTENCY_CONFLICT", "IDEMPOTENCY_CONFLICT");
          }
          try {
            return Invitation.parseFrom(Base64.getDecoder().decode((String) row.get("result")));
          } catch (InvalidProtocolBufferException error) {
            throw failure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE", "INVALID_INVITATION_RECEIPT");
          }
        });
  }

  private Mono<Invitation> saveMutation(DatabaseClient db, Mutation command, Invitation result) {
    OffsetDateTime now = offset(clock.instant());
    return db.sql("""
            INSERT INTO taska.idempotency_records
              (tenant_id,actor_id,operation_code,key,request_hash,operation_id,state,response,created_at,expires_at)
            VALUES (:tenant,:actor,:action,:key,:hash,:operation,'SUCCEEDED',
              jsonb_build_object('invitation',:result::text),:now,:expires)
            """).bind("tenant", command.actor().tenant()).bind("actor", command.actor().user())
        .bind("action", command.action()).bind("key", command.key()).bind("hash", command.hash())
        .bind("operation", UUID.randomUUID()).bind("result", Base64.getEncoder().encodeToString(result.toByteArray()))
        .bind("now", now).bind("expires", now.plusHours(24)).fetch().rowsUpdated().thenReturn(result);
  }

  Mono<InvitationPage> list(ListTenantInvitationsRpcRequest request) {
    return actor(request.getTenantId(), "listTenantInvitations", "read").flatMap(actor -> {
      int limit = request.getPage().getLimit() == 0 ? 50 : request.getPage().getLimit();
      if (limit < 1 || limit > 100) return Mono.error(invalid());
      var states = invitationStates(request);
      boolean pending = states.contains(Invitation.StateValue.STATE_PENDING);
      boolean expired = states.contains(Invitation.StateValue.STATE_EXPIRED);
      String filter = switch (states.size()) {
        case 0 -> "";
        case 1 -> pending ? ":PENDING" : ":EXPIRED";
        default -> ":PENDING,EXPIRED";
      };
      String namespace = actor.administrative() ? "invitations/admin/v1:" : "invitations/v1:";
      String binding = namespace + actor.tenant() + ":" + actor.user() + ":" + actor.version()
          + filter;
      var after = request.getPage().hasCursor() ? cursors.decode(request.getPage().getCursor(), binding) : null;
      var issued = after == null ? Instant.EPOCH : after.joinedAt();
      var id = after == null ? new UUID(0, 0) : after.userId();
      String query = "SELECT * FROM (" + ITEMS + """
          WHERE i.tenant_id=:tenant AND (:initial OR (i.issued_at,i.id)<(:issued,:id))
          ) invitations WHERE :unfiltered OR (:pending AND effective_state='PENDING')
            OR (:expired AND effective_state='EXPIRED')
          ORDER BY issued_at DESC,id DESC LIMIT :limit
          """;
      return tx.execute(db -> admin(db, actor, false).then(db.sql(query)
          .bind("tenant", actor.tenant()).bind("initial", after == null)
          .bind("unfiltered", states.isEmpty()).bind("pending", pending).bind("expired", expired)
          .bind("issued", offset(issued)).bind("id", id).bind("limit", limit + 1)
          .fetch().all().map(TenantInvitations::view).collectList()).map(items -> {
        var page = InvitationPage.newBuilder().addAllItems(items.subList(0, Math.min(limit, items.size())));
        if (items.size() > limit) {
          var last = items.get(limit - 1);
          page.setNextCursor(cursors.encode(binding, Math.max(1L, actor.version()), Instant.parse(last.getIssuedAt()),
              UUID.fromString(last.getId())));
        }
        return page.build();
      }));
    });
  }

  private static Set<Invitation.StateValue> invitationStates(ListTenantInvitationsRpcRequest request) {
    var values = request.getStatesList();
    if (values.isEmpty() && request.hasState()) {
      values = List.of(request.getState());
    } else if (request.hasState() && request.getState() != Invitation.StateValue.STATE_UNSPECIFIED) {
      throw invalid();
    }
    var states = EnumSet.noneOf(Invitation.StateValue.class);
    for (var value : values) {
      if ((value != Invitation.StateValue.STATE_PENDING && value != Invitation.StateValue.STATE_EXPIRED)
          || !states.add(value)) {
        throw invalid();
      }
    }
    return states;
  }

  private Mono<Actor> actor(String tenantId, String action, String scope) {
    UUID tenant = TenantRegistryService.uuid(tenantId);
    return VerifiedTenantContext.current().map(context -> {
      var claims = RpcContextBridge.details(context).getContext();
      if (!tenantId.equals(context.tenantId()) || !action.equals(context.action())
          || !context.scopes().contains(scope) || context.actorId() == null) {
        throw failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED", "INVITATION_ADMIN_REQUIRED");
      }
      UUID user = UUID.fromString(context.actorId());
      if (ru.taska.security.tenant.AdministrativeAccess.selectedTarget(claims)) {
        try {
          long generation = Long.parseLong(claims.getActorGeneration());
          if (generation > 0) return new Actor(tenant, user, generation, true);
        } catch (NumberFormatException ignored) {
          // A malformed generation cannot establish invitation authority.
        }
        throw failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED", "INVITATION_ADMIN_REQUIRED");
      }
      if (!claims.hasMembershipGeneration()
          || !Set.of(CredentialKind.CREDENTIAL_KIND_WEB_TENANT, CredentialKind.CREDENTIAL_KIND_USER_PAT,
              CredentialKind.CREDENTIAL_KIND_USER_OAUTH).contains(claims.getCredentialKind()))
        throw failure(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED", "INVITATION_ADMIN_REQUIRED");
      return new Actor(tenant, user, Long.parseLong(claims.getMembershipGeneration()), false);
    });
  }

  private Mono<Void> admin(DatabaseClient db, Actor actor, boolean writing) {
    if (actor.administrative()) {
      return db.sql("SELECT lifecycle FROM taska.tenants WHERE id=:tenant AND lifecycle<>'DELETED'")
          .bind("tenant", actor.tenant()).map((row, metadata) -> row.get("lifecycle", String.class))
          .one().switchIfEmpty(Mono.error(failure(DomainStatus.NOT_FOUND,
              "RESOURCE_NOT_FOUND", "TENANT_NOT_FOUND")))
          .flatMap(lifecycle -> "ACTIVE".equals(lifecycle) ? Mono.empty()
              : Mono.error(failure(DomainStatus.ABORTED, "INVALID_STATE", "TENANT_INACTIVE")));
    }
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
          if (writing) TenantCommandGuard.require(ru.taska.capability.Action.INVITATION_CREATE,
              TenantRestrictions.codes(row.get("independent_restrictions")));
        }).then();
  }

  private Draft validate(CreateTenantInvitationRpcRequest request) {
    var payload = request.getPayload();
    String email = payload.getEmail().strip().toLowerCase(Locale.ROOT);
    if (!validator.validate(new Address(email)).isEmpty())
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Invalid email address",
          Map.of("code", "VALIDATION_FAILED", "field", "email", "violation", "FORMAT",
              "reason", "INVITATION_INPUT"));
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
          if (!seen.add(grant.getProjectId()))
            throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Duplicate project grant",
                Map.of("code", "VALIDATION_FAILED", "field", "projectGrants.projectId",
                    "reason", "INVITATION_PROJECT_DUPLICATE"));
          if (!Set.of(ProjectGrant.RoleValue.ROLE_ADMIN,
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
      if (!Set.copyOf(ids).containsAll(checked.getT2()))
        throw failure(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE", "INVITATION_SOURCE");
      String missing = ids.stream().filter(id -> !checked.getT2().contains(id))
          .map(UUID::toString).collect(Collectors.joining(","));
      if (!missing.isEmpty())
        throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Selected project unavailable",
            Map.of("code", "VALIDATION_FAILED", "field", "projectGrants.projectId",
                "reason", "INVITATION_PROJECT_UNAVAILABLE", "projectIds", missing));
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
    return db.sql(ITEMS + """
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
    return PendingInvitations.closeForAddress(db, tenant, email)
        .then(db.sql("""
                    SELECT 1 FROM taska.tenant_invitations WHERE tenant_id=:tenant AND email_canonical=:email
                      AND state='PENDING'
                    """).bind("tenant", tenant).bind("email", email).fetch().one()
            .flatMap(row -> Mono.<Void>error(failure(DomainStatus.ABORTED, "INVALID_STATE",
                "INVITATION_ALREADY_PENDING"))));
  }

  private Mono<Long> invitationTtl(DatabaseClient db, Actor actor) {
    return db.sql("""
            SELECT d.key,coalesce(v.value,d.default_value)::text AS current
            FROM taska.platform_configuration_definitions d LEFT JOIN LATERAL (
                SELECT value FROM taska.platform_configuration_versions WHERE key=d.key
                  AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1
            ) v ON true WHERE d.key IN ('INVITATIONS','INVITATION_TTL_SECONDS')
            """).fetch().all().collectMap(row -> row.get("key").toString(), row -> row.get("current").toString())
        .map(row -> {
          if ("false".equals(row.get("INVITATIONS")) && !actor.administrative())
            throw failure(DomainStatus.PERMISSION_DENIED, "CAPABILITY_DISABLED", "INVITATIONS");
          if (!("true".equals(row.get("INVITATIONS")) || "false".equals(row.get("INVITATIONS")))
              || row.get("INVITATION_TTL_SECONDS") == null)
            throw failure(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED", "INVITATIONS");
          return Long.parseLong(row.get("INVITATION_TTL_SECONDS"));
        });
  }

  private Mono<Invitation> insert(DatabaseClient db, Actor actor, UUID key, Draft draft, long ttl,
      SeatQuotaStore.InvitationReservation reserve) {
    UUID invite = UUID.randomUUID(), ref = UUID.randomUUID();
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    Instant expires = now.plusSeconds(ttl);
    byte[] tokenHash = InvitationTokens.hash(tokens.token(actor.tenant(), invite, ref));
    return reserve.reserve(invite, expires).flatMap(seat ->
        db.sql("""
                        INSERT INTO taska.tenant_invitations
                          (id,tenant_id,email_canonical,inviter_id,inviter_version,administrative_inviter,
                           member_role,token_hash,secret_ref,
                           operation_id,request_hash,reservation_id,state,issued_at,expires_at)
                        VALUES (:id,:tenant,:email,:actor,:version,:administrative,:role,:token,:ref,:key,:hash,:seat,'PENDING',:now,:expires)
                        """).bind("id", invite).bind("tenant", actor.tenant()).bind("email", draft.email())
            .bind("actor", actor.user()).bind("version", actor.version())
            .bind("administrative", actor.administrative()).bind("role", draft.role())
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
        .then(ActivityWriter.append(db,actor.tenant(),actor.user(),actor.administrative(),
            "INVITATION_CREATED",invite))
        .then(enqueue(db, actor.tenant(), invite, ref, expires, now))
        .then(replay(db, actor, key, draft));
  }

  private static Mono<Long> enqueue(DatabaseClient db, UUID tenant, UUID invite, UUID ref,
      Instant expires, Instant now) {
    return db.sql("""
            INSERT INTO taska.invitation_private_dispatch(event_id,tenant_id,invitation_id,secret_ref,expires_at,next_attempt_at)
            VALUES(:event,:tenant,:id,:ref,:expires,:now)
            """).bind("event", UUID.randomUUID()).bind("tenant", tenant).bind("id", invite).bind("ref", ref)
        .bind("expires", offset(expires)).bind("now", offset(now)).fetch().rowsUpdated();
  }

  private static Invitation view(Map<String, Object> row) {
    var result = Invitation.newBuilder().setId(row.get("id").toString()).setTenantId(row.get("tenant_id").toString())
        .setEmail(row.get("email_canonical").toString()).setCreatedBy(row.get("inviter_id").toString())
        .setRole(Invitation.RoleValue.valueOf("ROLE_" + row.get("member_role")))
        .setState(Invitation.StateValue.valueOf("STATE_" + row.get("effective_state")))
        .setVersion(row.get("version").toString())
        .setIssuedAt(((OffsetDateTime) row.get("issued_at")).toInstant().toString())
        .setExpiresAt(((OffsetDateTime) row.get("expires_at")).toInstant().toString());
    if (result.getState() == Invitation.StateValue.STATE_PENDING) {
      Instant lastSend = ((OffsetDateTime) row.get("last_send")).toInstant();
      result.setResendAvailableAt(lastSend.plus(RESEND_COOLDOWN).toString());
    }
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

  static DomainException restricted(List<String> reasons) {
    return new DomainException(DomainStatus.PERMISSION_DENIED, "Invitation restricted",
        Map.of("code", "READ_ONLY", "reason", reasons.getFirst(), "reasons", String.join(",", reasons)));
  }

  static DomainException failure(DomainStatus status, String code, String reason) {
    return new DomainException(status, code, Map.of("code", code, "reason", reason));
  }
}
