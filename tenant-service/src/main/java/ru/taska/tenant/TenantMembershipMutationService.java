package ru.taska.tenant;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.LeaveTenantRpcRequest;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.api.b2b.v1.RemoveTenantMemberRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberRoleRpcRequest;
import ru.taska.api.b2b.v1.SetTenantMemberStateRpcRequest;
import ru.taska.capability.Action;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Сериализует изменения членства на строке компании, включая защиту последнего администратора. */
public final class TenantMembershipMutationService {
  private final TenantTransactionExecutor transactions;
  private final Clock clock;

  private record Command(
      UUID tenant,
      UUID actor,
      UUID target,
      String action,
      String role,
      String state,
      String key,
      long expected,
      byte[] hash,
      boolean leave,
      String actorGeneration,
      boolean administrative,
      boolean selectedAdministrativeLeave) {}

  private final SeatQuotaStore seats;

  public TenantMembershipMutationService(TenantTransactionExecutor transactions, Clock clock,
      SeatQuotaStore seats) {
    this.transactions = transactions;
    this.clock = clock;
    this.seats = seats;
  }

  public Mono<Membership> setRole(SetTenantMemberRoleRpcRequest request) {
    return command(
            request.getTenantId(),
            request.getUserId(),
            request.getMutation(),
            "setTenantMemberRole",
            request.getPayload().getRole().name(),
            null,
            false)
        .flatMap(c -> execute(c).map(Result::membership));
  }

  public Mono<Membership> setState(SetTenantMemberStateRpcRequest request) {
    return command(
            request.getTenantId(),
            request.getUserId(),
            request.getMutation(),
            "setTenantMemberState",
            null,
            request.getPayload().getState().name(),
            false)
        .flatMap(c -> execute(c).map(Result::membership));
  }

  public Mono<Operation> remove(RemoveTenantMemberRpcRequest request) {
    return command(
            request.getTenantId(),
            request.getUserId(),
            request.getMutation(),
            "removeTenantMember",
            null,
            "REMOVED",
            false)
        .flatMap(
            c ->
                execute(c)
                    .map(
                        r ->
                            Operation.newBuilder()
                                .setId(r.operation().toString())
                                .setType("removeTenantMember")
                                .setState(Operation.StateValue.STATE_SUCCEEDED)
                                .setTenantId(c.tenant().toString())
                                .setResourceId(c.target().toString())
                                .setCreatedAt(r.created().toString())
                                .setUpdatedAt(r.created().toString())
                                .build()));
  }

  public Mono<Operation> leave(LeaveTenantRpcRequest request) {
    if (!request.getPayload().getConfirmed())
      return Mono.error(
          TenantRegistryService.fail(DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED"));
    return command(
            request.getTenantId(),
            null,
            request.getMutation(),
            "leaveTenant",
            null,
            "REMOVED",
            true)
        .flatMap(
            c ->
                execute(c)
                    .map(
                        r ->
                            Operation.newBuilder()
                                .setId(r.operation().toString())
                                .setType("leaveTenant")
                                .setState(Operation.StateValue.STATE_SUCCEEDED)
                                .setTenantId(c.tenant().toString())
                                .setResourceId(c.target().toString())
                                .setCreatedAt(r.created().toString())
                                .setUpdatedAt(r.created().toString())
                                .build()));
  }

  private Mono<Command> command(
      String tenantValue,
      String targetValue,
      MutationOptions mutation,
      String action,
      String roleValue,
      String stateValue,
      boolean leave) {
    return Mono.defer(
        () -> {
          UUID tenant = TenantRegistryService.uuid(tenantValue);
          if ("setTenantMemberRole".equals(action)
              && !Set.of("ROLE_MEMBER", "ROLE_TENANT_ADMIN").contains(roleValue))
            throw TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
          if ("setTenantMemberState".equals(action)
              && !Set.of("STATE_ACTIVE", "STATE_SUSPENDED").contains(stateValue))
            throw TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
          if (!Set.of("setTenantMemberRole", "setTenantMemberState", "removeTenantMember", "leaveTenant")
              .contains(action))
            throw TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
          String key = mutation.getIdempotencyKey();
          TenantRegistryService.uuid(key);
          return VerifiedTenantContext.current()
              .onErrorMap(
                  IllegalStateException.class,
                  e ->
                      TenantRegistryService.fail(
                          DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
              .map(
                  verified -> {
                    var claims = RpcContextBridge.details(verified).getContext();
                    if (!tenantValue.equals(verified.tenantId())
                        || !action.equals(verified.action()))
                      throw TenantRegistryService.fail(
                          DomainStatus.PERMISSION_DENIED, "TENANT_MISMATCH");
                    boolean administrative =
                        !leave && ru.taska.security.tenant.AdministrativeAccess.selectedTarget(claims);
                    boolean selectedAdministrativeLeave =
                        leave && ru.taska.security.tenant.AdministrativeAccess.selectedWeb(claims);
                    boolean credential =
                        switch (claims.getCredentialKind()) {
                          case CREDENTIAL_KIND_WEB_TENANT ->
                              claims.hasSessionId() && !claims.getSessionId().isBlank();
                          case CREDENTIAL_KIND_ADMIN_PAT, CREDENTIAL_KIND_ADMIN_OAUTH -> administrative;
                          case CREDENTIAL_KIND_USER_PAT, CREDENTIAL_KIND_USER_OAUTH ->
                              claims.hasCredentialId() && !claims.getCredentialId().isBlank();
                          default -> false;
                        };
                    if (!credential
                        || verified.actorId() == null
                        || !verified.scopes().contains("write")
                        || claims.getActorGeneration().isBlank()
                        || (!administrative && !selectedAdministrativeLeave
                            && (!claims.hasMembershipGeneration()
                        || claims.getMembershipGeneration().isBlank())))
                      throw TenantRegistryService.fail(
                          DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
                    if (!leave && !mutation.hasExpectedVersion())
                      throw TenantRegistryService.fail(
                          DomainStatus.FAILED_PRECONDITION, "VERSION_CONFLICT");
                    long expected;
                    try {
                      expected =
                          Long.parseLong(
                              mutation.hasExpectedVersion()
                                  ? mutation.getExpectedVersion()
                                  : selectedAdministrativeLeave ? "0" : claims.getMembershipGeneration());
                      if (expected < 0 || expected == 0
                          && (!selectedAdministrativeLeave || mutation.hasExpectedVersion()))
                        throw new NumberFormatException();
                    } catch (NumberFormatException error) {
                      throw TenantRegistryService.fail(
                          DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
                    }
                    UUID actor = TenantRegistryService.uuid(verified.actorId());
                    UUID target = leave ? actor : TenantRegistryService.uuid(targetValue);
                    // У selectedWeb нет membershipGeneration. Отдельный digest сохраняет повторы
                    // выхода без If-Match, включая повтор после нового вступления. Старый v1 неизменен.
                    byte[] hash =
                        selectedAdministrativeLeave
                            ? TenantRegistryService.digest(
                                "taska:membership-leave:v3", action, tenant.toString(),
                                target.toString(), Long.toString(expected))
                            : leave || "setTenantMemberRole".equals(action)
                            ? TenantRegistryService.digest(
                                "taska:membership-mutation:v1",
                                action,
                                tenant.toString(),
                                target.toString(),
                                leave ? "REMOVED" : roleValue,
                                Long.toString(expected))
                            : TenantRegistryService.digest(
                                "taska:membership-mutation:v2",
                                action,
                                tenant.toString(),
                                target.toString(),
                                Objects.toString(roleValue, ""),
                                Objects.toString(stateValue, ""),
                                Long.toString(expected));
                    return new Command(
                        tenant,
                        actor,
                        target,
                        action,
                        roleValue,
                        stateValue,
                        key,
                        expected,
                        hash,
                        leave,
                        claims.getMembershipGeneration(),
                        administrative,
                        selectedAdministrativeLeave);
                  });
        });
  }

  private record Result(Membership membership, UUID operation, Instant created) {}

  private Mono<Result> execute(Command c) {
    Action action = switch (c.action()) {
      case "setTenantMemberRole" -> Action.MEMBERSHIP_ROLE_UPDATE;
      case "setTenantMemberState" -> "STATE_ACTIVE".equals(c.state())
          ? Action.MEMBERSHIP_REACTIVATE : Action.MEMBERSHIP_SUSPEND;
      case "leaveTenant" -> Action.MEMBERSHIP_LEAVE;
      case "removeTenantMember" -> Action.MEMBERSHIP_REMOVE;
      default -> throw TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
    };
    if (c.leave() || action == Action.MEMBERSHIP_REMOVE)
      return transactions.execute(db -> execute(db, c, action, null));
    return seats.commandGuard().snapshot(c.tenant(), c.administrative())
        .flatMap(snapshot -> transactions.execute(db -> execute(db, c, action, snapshot)));
  }

  private Mono<Result> execute(
      DatabaseClient db, Command c, Action action, TenantCommandGuard.Snapshot snapshot) {
    return AccountAdmission.lock(db, c.actor(), c.target())
        .then(AccountAdmission.open(db, c.actor()))
        .then(db.sql("SELECT owner_id,lifecycle FROM taska.tenants WHERE id=:tenant FOR UPDATE")
        .bind("tenant", c.tenant())
        .fetch()
        .one())
        .switchIfEmpty(
            Mono.error(TenantRegistryService.fail(DomainStatus.NOT_FOUND, "TENANT_NOT_FOUND")))
        .flatMap(
            tenant -> {
              if (!"ACTIVE".equals(tenant.get("lifecycle")))
                return Mono.error(
                    TenantRegistryService.fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE"));
              UUID owner = (UUID) tenant.get("owner_id");
              Mono<Void> authorized =
                  c.administrative()
                      ? Mono.empty()
                      : member(db, c.tenant(), c.actor())
                      .switchIfEmpty(
                          Mono.error(
                              TenantRegistryService.fail(
                                  c.selectedAdministrativeLeave()
                                      ? DomainStatus.PERMISSION_DENIED : DomainStatus.NOT_FOUND,
                                  c.selectedAdministrativeLeave()
                                      ? "MEMBERSHIP_INACTIVE" : "TENANT_NOT_FOUND")))
                      .doOnNext(
                          actor -> {
                            if (!"ACTIVE".equals(actor.get("status")))
                              throw TenantRegistryService.fail(
                                      DomainStatus.PERMISSION_DENIED, "MEMBERSHIP_INACTIVE");
                            if (!c.selectedAdministrativeLeave()
                                && !actor.get("version").toString().equals(c.actorGeneration()))
                              throw TenantRegistryService.fail(
                                      DomainStatus.UNAUTHENTICATED, "TOKEN_REVOKED");
                            if (!c.leave() && !"TENANT_ADMIN".equals(actor.get("role")))
                              throw TenantRegistryService.fail(
                                      DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
                              })
                          .then();
                            Mono<Result> fresh =
                  authorized.then(
                      Mono.defer(
                          () -> {
                            Mono<Result> previous = c.leave() ? Mono.empty() : replay(db, c, owner);
                            return previous.switchIfEmpty(
                                member(db, c.tenant(), c.target())
                                    .switchIfEmpty(
                                        Mono.error(
                                            TenantRegistryService.fail(
                                                DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
                                    .flatMap(target -> seats.commandGuard()
                                        .check(db, c.tenant(), action, c.administrative(), snapshot)
                                        .then(Mono.defer(() -> change(db, c, target, owner)))));
                          }));
              // Успешный выход отзывает поколение членства. Тот же запрос читает лишь собственную
              // квитанцию и не может удалить новое членство при повторном вступлении.
              return c.leave() ? replay(db, c, owner).switchIfEmpty(fresh) : fresh;
            });
  }

  private Mono<Map<String, Object>> member(DatabaseClient db, UUID tenant, UUID user) {
    return db.sql(
            "SELECT tenant_id,user_id,role,status,version,joined_at FROM"
                + " taska.tenant_memberships WHERE tenant_id=:tenant AND user_id=:user")
        .bind("tenant", tenant)
        .bind("user", user)
        .fetch()
        .one();
  }

  private static byte[] bytes(Object value) {
    if (value instanceof byte[] array) return array;
    ByteBuffer buffer = ((ByteBuffer) value).duplicate();
    byte[] array = new byte[buffer.remaining()];
    buffer.get(array);
    return array;
  }

  private Mono<Result> replay(DatabaseClient db, Command c, UUID owner) {
    return db.sql(
            "SELECT request_hash,operation_id,created_at, response->>'role' AS"
                + " role,response->>'status' AS status, (response->>'version')::bigint AS version"
                + " FROM taska.idempotency_records WHERE tenant_id=:tenant AND actor_id=:actor AND"
                + " operation_code=:action AND key=:key")
        .bind("tenant", c.tenant())
        .bind("actor", c.actor())
        .bind("action", c.action())
        .bind("key", c.key())
        .fetch()
        .one()
        .map(
            row -> {
              if (!MessageDigest.isEqual(c.hash(), bytes(row.get("request_hash"))))
                throw TenantRegistryService.fail(DomainStatus.ABORTED, "IDEMPOTENCY_CONFLICT");
              Map<String, Object> member = new HashMap<>(row);
              member.put("tenant_id", c.tenant());
              member.put("user_id", c.target());
              member.put("owner_id", owner);
              return new Result(
                  TenantMembershipService.publicMember(member),
                  (UUID) row.get("operation_id"),
                  ((OffsetDateTime) row.get("created_at")).toInstant());
            });
  }

  private Mono<Result> change(
      DatabaseClient db, Command c, Map<String, Object> target, UUID owner) {
    if (c.expected() != 0 && ((Number) target.get("version")).longValue() != c.expected())
      return Mono.error(TenantRegistryService.fail(DomainStatus.ABORTED, "VERSION_CONFLICT"));
    String oldRole = target.get("role").toString();
    String oldStatus = target.get("status").toString();
    String requestedState = c.state() == null ? null : c.state().substring(6);
    String newRole;
    String newStatus;
    switch (c.action()) {
      case "setTenantMemberRole" -> {
        if (!"ACTIVE".equals(oldStatus))
          return Mono.error(TenantRegistryService.fail(DomainStatus.ABORTED, "INVALID_STATE"));
        newRole = c.role().substring(5);
        newStatus = "ACTIVE";
      }
      case "setTenantMemberState" -> {
        if ("ACTIVE".equals(requestedState)) {
          if (!"SUSPENDED".equals(oldStatus))
            return Mono.error(TenantRegistryService.fail(DomainStatus.ABORTED, "INVALID_STATE"));
          // D63: reactivation never restores tenant-admin or project capabilities.
          newRole = "MEMBER";
          newStatus = "ACTIVE";
        } else {
          if (!"ACTIVE".equals(oldStatus))
            return Mono.error(TenantRegistryService.fail(DomainStatus.ABORTED, "INVALID_STATE"));
          newRole = oldRole;
          newStatus = "SUSPENDED";
        }
      }
      case "removeTenantMember", "leaveTenant" -> {
        if (!Set.of("ACTIVE", "SUSPENDED").contains(oldStatus))
          return Mono.error(TenantRegistryService.fail(DomainStatus.ABORTED, "INVALID_STATE"));
        newRole = oldRole;
        newStatus = "REMOVED";
      }
      default -> throw TenantRegistryService.fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
    }
    if (c.target().equals(owner)
        && (!"TENANT_ADMIN".equals(newRole) || !"ACTIVE".equals(newStatus)))
      return Mono.error(
          TenantRegistryService.fail(
              DomainStatus.FAILED_PRECONDITION, "OWNER_MEMBERSHIP_PROTECTED"));
    boolean changed = !oldRole.equals(newRole) || !oldStatus.equals(newStatus);
    boolean revokesAccess = !"ACTIVE".equals(newStatus);
    boolean revokesInvitations =
        "TENANT_ADMIN".equals(oldRole)
            && (!"TENANT_ADMIN".equals(newRole) || revokesAccess);
    String cleanupScopes = cleanupScopes(revokesAccess, revokesInvitations);
    Mono<Long> adminCount =
        "ACTIVE".equals(oldStatus)
                && "TENANT_ADMIN".equals(oldRole)
                && (!"ACTIVE".equals(newStatus) || !"TENANT_ADMIN".equals(newRole))
            ? db.sql(
                    "SELECT count(*) AS n FROM taska.tenant_memberships WHERE tenant_id=:tenant"
                        + " AND role='TENANT_ADMIN' AND status='ACTIVE'"
                        + " AND user_id<>:target AND NOT taska.account_admission_closed(user_id)")
                .bind("tenant", c.tenant())
                .bind("target", c.target())
                .map((r, m) -> r.get("n", Long.class))
                .one()
            : Mono.just(2L);
    Mono<Void> admission =
        "ACTIVE".equals(newStatus)
                && (!"ACTIVE".equals(oldStatus)
                    || "TENANT_ADMIN".equals(newRole) && !"TENANT_ADMIN".equals(oldRole))
            ? AccountAdmission.open(db, c.target())
            : Mono.empty();
    Mono<Long> guardedAdminCount = admission.then(adminCount);
    return guardedAdminCount.flatMap(
        count -> {
          if (count < 1)
            return Mono.error(
                TenantRegistryService.fail(DomainStatus.FAILED_PRECONDITION, "LAST_ADMIN"));
          // PostgreSQL хранит микросекунды: первый ответ и replay должны совпадать.
          Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
          UUID operation = UUID.randomUUID();
          Mono<Map<String, Object>> updated =
              changed
                  ? db.sql(
                          "UPDATE taska.tenant_memberships SET role=:role,status=:status,"
                              + " version=version+1, suspended_at=CASE WHEN :suspended THEN :now"
                              + " WHEN :active THEN NULL ELSE suspended_at END, removed_at=CASE"
                              + " WHEN :removed THEN :now ELSE removed_at END WHERE"
                              + " tenant_id=:tenant AND user_id=:target RETURNING"
                              + " tenant_id,user_id,role,status,version")
                      .bind("role", newRole)
                      .bind("status", newStatus)
                      .bind("suspended", "SUSPENDED".equals(newStatus))
                      .bind("active", "ACTIVE".equals(newStatus))
                      .bind("removed", "REMOVED".equals(newStatus))
                      .bind("now", now.atOffset(ZoneOffset.UTC))
                      .bind("tenant", c.tenant())
                      .bind("target", c.target())
                      .fetch()
                      .one()
                  : Mono.just(target);
          return updated.flatMap(
              row -> {
                long version = ((Number) row.get("version")).longValue();
                Map<String, Object> response = new HashMap<>(row);
                response.put("owner_id", owner);
                Membership membership = TenantMembershipService.publicMember(response);
                Mono<?> event =
                    changed
                        ? db.sql(
                                "UPDATE taska.tenants SET membership_version=membership_version+1,"
                                    + " updated_at=:now WHERE id=:tenant")
                            .bind("tenant", c.tenant())
                            .bind("now", now.atOffset(ZoneOffset.UTC))
                            .fetch()
                            .rowsUpdated()
                            .then(
                                db.sql(
                                        "INSERT INTO taska.outbox_events"
                                            + "(id,tenant_id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)"
                                            + " VALUES"
                                            + "(:id,:tenant,'MEMBERSHIP',:target,:version,'TenantMembershipChanged',2,"
                                            + "jsonb_build_object('tenantId',:tenant::text,'userId',:target::text,"
                                            + "'actorId',:actor::text,'role',:role,'status',:status,'result','SUCCEEDED',"
                                            + "'previousVersion',:previousVersion,'revokedAt',CASE"
                                            + " WHEN :revokesAccess THEN"
                                            + " to_jsonb(:now::timestamptz) ELSE NULL"
                                            + " END,'cleanupScopes',CAST(:cleanupScopes AS jsonb)),"
                                            + ":operation,'NEW',:now)")
                                    .bind("id", UUID.randomUUID())
                                    .bind("tenant", c.tenant())
                                    .bind("target", c.target())
                                    .bind("version", version)
                                    .bind("actor", c.actor())
                                    .bind("role", newRole)
                                    .bind("status", newStatus)
                                    .bind(
                                        "previousVersion",
                                        ((Number) target.get("version")).longValue())
                                    .bind("revokesAccess", revokesAccess)
                                    .bind("cleanupScopes", cleanupScopes)
                                    .bind("operation", operation)
                                    .bind("now", now.atOffset(ZoneOffset.UTC))
                                    .fetch()
                                    .rowsUpdated())
                        : Mono.empty();
                return event
                    .then(revokesInvitations && changed
                        ? PendingInvitations.revokeForInviter(db, c.tenant(), c.target())
                            .flatMap(closed -> closed == 0 ? Mono.empty()
                                : seats.reconcileMemberships(db, c.tenant()))
                        : Mono.empty())
                    .then(
                        db.sql(
                                "INSERT INTO taska.membership_audit"
                                    + "(id,tenant_id,actor_id,target_user_id,action,result,old_role,new_role,old_status,new_status,membership_version,operation_id,created_at)"
                                    + " VALUES"
                                    + "(:id,:tenant,:actor,:target,:action,:result,:oldRole,:newRole,:oldStatus,"
                                    + ":newStatus,:version,:operation,:now)")
                            .bind("id", UUID.randomUUID())
                            .bind("tenant", c.tenant())
                            .bind("actor", c.actor())
                            .bind("target", c.target())
                            .bind("action", c.action())
                            .bind("result", changed ? "SUCCEEDED" : "NO_CHANGE")
                            .bind("oldRole", oldRole)
                            .bind("newRole", newRole)
                            .bind("oldStatus", oldStatus)
                            .bind("newStatus", newStatus)
                            .bind("version", version)
                            .bind("operation", operation)
                            .bind("now", now.atOffset(ZoneOffset.UTC))
                            .fetch()
                            .rowsUpdated())
                    .then(changed ? ActivityWriter.append(db,c.tenant(),c.actor(),c.administrative(),
                        ActivityWriter.membershipKind(c.action(),newStatus),c.target()) : Mono.empty())
                    .then(
                        !oldStatus.equals(newStatus)
                            ? refreshSeatUsage(db, c.tenant(), now)
                            : Mono.empty())
                    .then(
                        db.sql(
                                "INSERT INTO taska.idempotency_records"
                                    + "(tenant_id,actor_id,operation_code,key,request_hash,operation_id,state,response,created_at,expires_at)"
                                    + " VALUES (:tenant,:actor,:action,:key,:hash,:operation,"
                                    + "'SUCCEEDED',jsonb_build_object('role',:role,'status',:status,'version',:version),"
                                    + ":now,:expires)")
                            .bind("tenant", c.tenant())
                            .bind("actor", c.actor())
                            .bind("action", c.action())
                            .bind("key", c.key())
                            .bind("hash", c.hash())
                            .bind("operation", operation)
                            .bind("role", newRole)
                            .bind("status", newStatus)
                            .bind("version", version)
                            .bind("now", now.atOffset(ZoneOffset.UTC))
                            .bind(
                                "expires", now.plus(Duration.ofHours(24)).atOffset(ZoneOffset.UTC))
                            .fetch()
                            .rowsUpdated())
                    .thenReturn(new Result(membership, operation, now));
              });
        });
  }

  private static String cleanupScopes(boolean access, boolean invitations) {
    var scopes = new java.util.ArrayList<String>(3);
    if (access) {
      scopes.add("PROJECT_GRANTS");
      scopes.add("ISSUE_ASSIGNMENTS");
    }
    if (invitations) scopes.add("PENDING_INVITATIONS");
    return scopes.stream()
        .map(value -> "\"" + value + "\"")
        .collect(java.util.stream.Collectors.joining(",", "[", "]"));
  }

  /**
   * Keeps the SEAT projection identical to the authoritative membership rows in this transaction.
   */
  private static Mono<Void> refreshSeatUsage(DatabaseClient db, UUID tenant, Instant now) {
    return db.sql(
            "INSERT INTO taska.quota_counters(tenant_id,resource,scope_id)"
                + " VALUES(:tenant,'SEAT',:tenant) ON CONFLICT DO NOTHING")
        .bind("tenant", tenant)
        .fetch()
        .rowsUpdated()
        .then(
            db.sql(
                    """
                    WITH actual AS (
                      SELECT
                        (SELECT count(*) FROM taska.tenant_memberships
                         WHERE tenant_id=:tenant AND status IN ('ACTIVE','SUSPENDED')) used,
                        (SELECT coalesce(sum(amount),0)::bigint FROM taska.quota_reservations
                         WHERE tenant_id=:tenant AND resource='SEAT' AND state='ACTIVE') reserved
                    )
                    UPDATE taska.quota_counters c
                    SET used=a.used,reserved=a.reserved,reconciled_at=:now,
                        version=c.version+CASE
                          WHEN c.used<>a.used OR c.reserved<>a.reserved THEN 1 ELSE 0 END
                    FROM actual a
                    WHERE c.tenant_id=:tenant AND c.resource='SEAT'
                    """)
                .bind("tenant", tenant)
                .bind("now", now.atOffset(ZoneOffset.UTC))
                .fetch()
                .rowsUpdated()
                .then());
  }
}
