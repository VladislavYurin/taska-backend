package ru.taska.tenant;

import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AcceptTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.ApplyInvitationProjectGrantResult;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.GrantedInvitationProject;
import ru.taska.api.b2b.v1.InvitationInvitee;
import ru.taska.api.b2b.v1.InvitationRegistrationGrant;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.api.b2b.v1.SkippedProjectGrant;
import ru.taska.api.b2b.v1.TenantInvitationAcceptance;
import ru.taska.api.b2b.v1.TenantInvitationAccessRequest;
import ru.taska.api.b2b.v1.TenantInvitationPreview;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.InvitationTokenAddress;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

@Component
class TenantInvitationAcceptanceService {
  private record Target(UUID tenant, UUID invitation, byte[] hash) {}
  private record Admission(UUID tenant, UUID id, UUID ref, AdministrativeInviters.Sender sender, UUID seat, long fence,
      String email, String tenantName, String role, Instant expires, String state,
      boolean inviterActive, List<String> blockedReasons, UUID acceptedBy, UUID registration,
      long acceptedVersion) {
    UUID inviter() { return sender.user(); }
  }
  private record GrantState(ProjectGrant grant, String outcome, String reason, String name) {}
  private record Accepted(Admission admission, Membership membership) {}

  private final TenantTransactionExecutor transactions;
  private final SeatQuotaStore seats;
  private final AdministrativeInviters inviters;
  private final ObjectProvider<ManagedDomainReads> reads;

  TenantInvitationAcceptanceService(TenantTransactionExecutor transactions, SeatQuotaStore seats,
      ObjectProvider<ManagedDomainReads> reads, AdministrativeInviters inviters) {
    this.inviters = inviters;
    this.transactions = transactions;
    this.seats = seats;
    this.reads = reads;
  }

  Mono<TenantInvitationPreview> preview(TenantInvitationAccessRequest request) {
    return target(request.getToken(), "previewTenantInvitation")
        .flatMap(this::verified)
        .flatMap(invitation -> {
          requirePending(invitation);
          return new GrpcInvitationSources(reads).account(invitation.tenant(), invitation.email(),
                  invitation.id(), invitation.ref())
              .map(account -> TenantInvitationPreview.newBuilder()
                  .setTenantName(invitation.tenantName()).setInvitedEmailMasked(mask(invitation.email()))
                  .setExpiresAt(invitation.expires().toString()).setRequiresAccount(account.isPresent())
                  .setAcceptanceOpen(invitation.blockedReasons().isEmpty())
                  .addAllAcceptanceBlockedReasons(invitation.blockedReasons()).build());
        });
  }

  Mono<InvitationRegistrationGrant> beginRegistration(TenantInvitationAccessRequest request) {
    return target(request.getToken(), "beginTenantInvitationRegistration")
        .flatMap(this::verified)
        .flatMap(invitation -> {
          if ("ACCEPTED".equals(invitation.state()) && invitation.registration() != null)
            return Mono.just(InvitationRegistrationGrant.newBuilder()
                .setGrantId(invitation.registration().toString()).build());
          requireAcceptable(invitation);
          Instant limit = Instant.now().plusSeconds(540);
          return sources().stage(invitation.tenant(), invitation.id(), invitation.ref(), invitation.email(),
              invitation.expires().isBefore(limit) ? invitation.expires() : limit);
        });
  }

  Mono<TenantInvitationAcceptance> accept(AcceptTenantInvitationRpcRequest request) {
    return target(request.getToken(), "acceptTenantInvitation").flatMap(target -> {
      UUID operation = TenantRegistryService.uuid(request.getIdempotencyKey());
      UUID registration = request.hasRegistrationGrantId()
          ? TenantRegistryService.uuid(request.getRegistrationGrantId()) : null;
      return verified(target)
          .flatMap(invitation -> {
            if (!"ACCEPTED".equals(invitation.state())) requireAcceptable(invitation);
            return sources().resolve(target.tenant(), invitation.id(), invitation.ref(),
                invitation.email(), request).onErrorMap(StatusRuntimeException.class, error -> {
                  if ("ACCEPTED".equals(invitation.state()) && "INVITATION_EMAIL_MISMATCH"
                      .equals(GrpcErrorDetails.decode(error.getTrailers()).get("code"))) {
                    return fail(DomainStatus.ABORTED, "INVALID_STATE");
                  }
                  return error;
                }).flatMap(recipient -> accept(target, invitation, recipient, operation, registration));
          })
          .flatMap(accepted -> continueAcceptance(accepted));
    });
  }

  private Mono<Admission> verified(Target target) {
    return transactions.execute(db -> load(db, target))
        .flatMap(invitation -> verifySender(invitation).thenReturn(invitation));
  }

  private Mono<Void> verifySender(Admission invitation) {
    // A replay can read the original recipient's membership, never create a new one.
    if ("ACCEPTED".equals(invitation.state())) return Mono.empty();
    requirePending(invitation);
    if (!invitation.sender().administrative()) return Mono.empty();
    return inviters.check(invitation.tenant(), invitation.sender()).flatMap(active ->
        active ? Mono.empty() : Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  private Mono<Accepted> accept(Target target, Admission firstRead, InvitationInvitee recipient,
      UUID operation, UUID registration) {
    UUID user = TenantRegistryService.uuid(recipient.getUserId());
    java.util.function.Function<DatabaseClient, Mono<Accepted>> mutation =
        db -> AccountAdmission.lock(db, firstRead.inviter(), user)
        .then(AccountAdmission.open(db, user))
        .then(seats.lock(db, target.tenant()))
        // The remote proof is bound to the exact sender that was checked before acquiring locks.
        .then(load(db, target))
        .doOnNext(locked -> firstRead.sender().requireSame(locked.sender()))
        .flatMap(invitation -> acceptLocked(db, invitation, recipient, operation, registration));
    if ("PENDING".equals(firstRead.state()) && firstRead.sender().administrative())
      return inviters.admit(target.tenant(), firstRead.sender(), mutation);
    return transactions.execute(mutation);
  }

  private Mono<Accepted> acceptLocked(DatabaseClient db, Admission invitation,
      InvitationInvitee recipient, UUID operation, UUID registration) {
    UUID user = TenantRegistryService.uuid(recipient.getUserId());
    if (!invitation.email().equals(recipient.getEmail()))
      return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "INVITATION_EMAIL_MISMATCH"));
    if ("ACCEPTED".equals(invitation.state())) {
      if (!user.equals(invitation.acceptedBy()))
        return Mono.error(fail(DomainStatus.ABORTED, "INVALID_STATE"));
      return membership(db, invitation.tenant(), recipient)
          .map(member -> new Accepted(invitation, member));
    }

    requireAcceptable(invitation);
    return db.sql("""
            SELECT 1 FROM taska.tenant_invitations
            WHERE tenant_id=:tenant AND accepted_by=:user AND acceptance_operation_id=:operation
            """).bind("tenant", invitation.tenant()).bind("user", user).bind("operation", operation)
        .fetch().one()
        .flatMap(row -> Mono.<Accepted>error(fail(DomainStatus.ABORTED, "IDEMPOTENCY_CONFLICT")))
        .switchIfEmpty(Mono.defer(() -> membership(db, invitation.tenant(), recipient)
            .filter(member -> member.getState() != Membership.StateValue.STATE_REMOVED)
            .flatMap(member -> {
              if (member.getState() == Membership.StateValue.STATE_SUSPENDED) {
                return Mono.error(TenantInvitations.failure(
                    DomainStatus.ABORTED, "INVALID_STATE", "MEMBERSHIP_SUSPENDED"));
              }
              return seats.releaseInvitationLocked(db, invitation.tenant(), invitation.id(),
                  invitation.seat(), invitation.fence()).thenReturn(member);
            })
            .switchIfEmpty(Mono.defer(() -> seats.commitInvitationLocked(db, invitation.tenant(),
                    invitation.id(), invitation.seat(), invitation.fence(), user,
                    connection -> insertMembership(connection, invitation, user, operation))
                .onErrorMap(DomainException.class, error ->
                    "RESERVATION_EXPIRED".equals(error.getDetails().get("reason"))
                        ? fail(DomainStatus.FAILED_PRECONDITION, "INVITATION_EXPIRED") : error)
                .then(membership(db, invitation.tenant(), recipient))))
            .flatMap(member -> persistAcceptance(db, invitation, member, operation, registration)
                .thenReturn(new Accepted(new Admission(invitation.tenant(), invitation.id(),
                    invitation.ref(), invitation.sender(), invitation.seat(), invitation.fence(),
                    invitation.email(), invitation.tenantName(), invitation.role(), invitation.expires(),
                    "ACCEPTED", invitation.inviterActive(), invitation.blockedReasons(), user,
                    registration, Long.parseLong(member.getVersion())), member)))));
  }

  private Mono<Void> insertMembership(DatabaseClient db, Admission invitation, UUID user, UUID operation) {
    return db.sql("""
            INSERT INTO taska.tenant_memberships(tenant_id,user_id,role,status)
            VALUES(:tenant,:user,:role,'ACTIVE')
            ON CONFLICT(tenant_id,user_id) DO UPDATE SET status='ACTIVE',role=excluded.role,
              version=taska.tenant_memberships.version+1,joined_at=clock_timestamp(),
              removed_at=NULL,suspended_at=NULL
            WHERE taska.tenant_memberships.status='REMOVED'
            RETURNING version
            """).bind("tenant", invitation.tenant()).bind("user", user).bind("role", invitation.role())
        .map((row, metadata) -> row.get("version", Long.class)).one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.ABORTED, "INVALID_STATE")))
        .flatMap(version -> db.sql("""
            INSERT INTO taska.outbox_events(id,tenant_id,aggregate_type,aggregate_id,
                aggregate_version,event_type,schema_version,payload,operation_id,status,created_at)
            VALUES (:event,:tenant,'MEMBERSHIP',:user,:version,'TenantMembershipChanged',2,
                jsonb_build_object('tenantId',:tenant::text,'userId',:user::text,'actorId',:inviter::text,
                    'role',:role::text,'status','ACTIVE','result','SUCCEEDED',
                    'previousVersion',:previous,'revokedAt',NULL,'cleanupScopes','[]'::jsonb),
                :operation,'NEW',clock_timestamp())
            """).bind("event", UUID.randomUUID()).bind("tenant", invitation.tenant()).bind("user", user)
            .bind("version", version).bind("inviter", invitation.inviter()).bind("role", invitation.role())
            .bind("previous", version - 1).bind("operation", operation).fetch().rowsUpdated())
        .then(db.sql("""
            UPDATE taska.tenants SET membership_version=membership_version+1,updated_at=clock_timestamp()
            WHERE id=:tenant
            """).bind("tenant", invitation.tenant()).fetch().rowsUpdated()).then();
  }

  private Mono<Void> persistAcceptance(DatabaseClient db, Admission invitation, Membership member,
      UUID operation, UUID registration) {
    var update = db.sql("""
        UPDATE taska.tenant_invitations SET state='ACCEPTED',accepted_by=:user,accepted_at=clock_timestamp(),
            acceptance_operation_id=:operation,acceptance_registration_id=:registration,
            accepted_membership_version=:membership,version=version+1
        WHERE tenant_id=:tenant AND id=:invite AND state='PENDING' AND expires_at>clock_timestamp()
        """).bind("tenant", invitation.tenant()).bind("invite", invitation.id())
        .bind("user", UUID.fromString(member.getUserId())).bind("operation", operation)
        .bind("membership", Long.parseLong(member.getVersion()));
    return (registration == null ? update.bindNull("registration", UUID.class)
            : update.bind("registration", registration)).fetch().rowsUpdated()
        .flatMap(rows -> rows == 1 ? Mono.empty()
            : Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "INVITATION_EXPIRED")));
  }

  private Mono<TenantInvitationAcceptance> continueAcceptance(Accepted accepted) {
    Admission invitation = accepted.admission();
    Membership member = accepted.membership();
    Mono<Void> activate = invitation.registration() == null ? Mono.empty()
        : sources().activate(invitation.tenant(), invitation.id(), invitation.registration(),
            invitation.acceptedBy()).then();

    return activate.then(transactions.execute(db -> states(db, invitation).collectList()))
        .flatMapMany(Flux::fromIterable)
        .concatMap(state -> completeGrant(invitation, member, state))
        .collectList().map(states -> {
          var result = TenantInvitationAcceptance.newBuilder().setMembership(member);
          for (GrantState state : states) {
            if ("APPLIED".equals(state.outcome())) {
              result.addGrantedProjects(GrantedInvitationProject.newBuilder()
                  .setProjectId(state.grant().getProjectId()).setRole(state.grant().getRole())
                  .setProjectName(state.name()));
            } else {
              result.addSkippedProjects(SkippedProjectGrant.newBuilder().setProjectId(state.grant().getProjectId())
                  .setReason(SkippedProjectGrant.ReasonValue.valueOf("REASON_" + state.reason())));
            }
          }
          return result.build();
        });
  }

  private Mono<GrantState> completeGrant(Admission invitation, Membership member, GrantState state) {
    if ("SKIPPED".equals(state.outcome())) return Mono.just(state);
    ProjectGrant grant = state.grant();
    Mono<GrantState> decision;
    if (member.getState() != Membership.StateValue.STATE_ACTIVE
        || Long.parseLong(member.getVersion()) != invitation.acceptedVersion()) {
      decision = Mono.just(new GrantState(grant, "SKIPPED", "PROJECT_UNAVAILABLE", null));
    } else {
      decision = sources().apply(invitation.tenant(), invitation.id(), invitation.acceptedBy(),
          invitation.inviter(), invitation.acceptedVersion(), grant).map(reply -> outcome(grant, reply));
    }

    if ("APPLIED".equals(state.outcome())) return decision;
    return decision.flatMap(result -> transactions.execute(db -> {
      var update = db.sql("""
          UPDATE taska.invitation_project_grants SET outcome=:outcome,outcome_reason=:reason,
              granted_project_name=:name
          WHERE tenant_id=:tenant AND invitation_id=:invite AND project_id=:project AND outcome IS NULL
          """).bind("tenant", invitation.tenant()).bind("invite", invitation.id())
          .bind("project", UUID.fromString(grant.getProjectId())).bind("outcome", result.outcome());
      update = result.reason() == null ? update.bindNull("reason", String.class) : update.bind("reason", result.reason());
      update = result.name() == null ? update.bindNull("name", String.class) : update.bind("name", result.name());
      return update.fetch().rowsUpdated().thenMany(states(db, invitation))
          .filter(row -> row.grant().getProjectId().equals(grant.getProjectId())).single()
          .map(stored -> "APPLIED".equals(stored.outcome()) ? result : stored);
    }));
  }

  private static GrantState outcome(ProjectGrant grant, ApplyInvitationProjectGrantResult reply) {
    if (reply.hasGranted() && reply.getGranted().getProjectId().equals(grant.getProjectId())
        && reply.getGranted().getRole() == grant.getRole() && !reply.getGranted().getProjectName().isBlank())
      return new GrantState(grant, "APPLIED", null, reply.getGranted().getProjectName());
    if (reply.hasSkipped() && reply.getSkipped().getProjectId().equals(grant.getProjectId())
        && Set.of(SkippedProjectGrant.ReasonValue.REASON_PROJECT_REMOVED,
            SkippedProjectGrant.ReasonValue.REASON_PROJECT_UNAVAILABLE).contains(reply.getSkipped().getReason()))
      return new GrantState(grant, "SKIPPED", reply.getSkipped().getReason().name().substring(7), null);
    throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }

  private static Flux<GrantState> states(DatabaseClient db, Admission invitation) {
    return db.sql("""
            SELECT project_id,project_role,outcome,outcome_reason,granted_project_name
            FROM taska.invitation_project_grants WHERE tenant_id=:tenant AND invitation_id=:invite
            ORDER BY project_id
            """).bind("tenant", invitation.tenant()).bind("invite", invitation.id())
        .map((r, m) -> new GrantState(ProjectGrant.newBuilder()
            .setProjectId(r.get("project_id", UUID.class).toString())
            .setRole(ProjectGrant.RoleValue.valueOf("ROLE_" + r.get("project_role", String.class))).build(),
            r.get("outcome", String.class), r.get("outcome_reason", String.class),
            r.get("granted_project_name", String.class))).all();
  }

  private static Mono<Membership> membership(DatabaseClient db, UUID tenant, InvitationInvitee recipient) {
    return db.sql("""
            SELECT m.*,t.owner_id FROM taska.tenant_memberships m JOIN taska.tenants t ON t.id=m.tenant_id
            WHERE m.tenant_id=:tenant AND m.user_id=:user
            """).bind("tenant", tenant).bind("user", UUID.fromString(recipient.getUserId()))
        .fetch().one().map(r -> TenantMembershipService.publicMember(r).toBuilder()
            .setDisplayName(recipient.getDisplayName()).setEmail(recipient.getEmail()).build());
  }

  private static Mono<Admission> load(DatabaseClient db, Target target) {
    return db.sql("""
            SELECT i.tenant_id,i.id,i.secret_ref,i.inviter_id,i.inviter_version,i.administrative_inviter,
                i.reservation_id,i.email_canonical,
                i.member_role,i.expires_at,i.state,i.accepted_by,i.acceptance_registration_id,
                coalesce(i.accepted_membership_version,0) AS accepted_membership_version,
                r.fence,t.name,
                (i.administrative_inviter OR EXISTS (SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id
                    AND m.user_id=i.inviter_id AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
                    AND m.version=i.inviter_version))
                    AND NOT taska.account_admission_closed(i.inviter_id) AS inviter_active,
                t.lifecycle, ARRAY(SELECT q.kind FROM taska.tenant_restrictions q
                    WHERE q.tenant_id=t.id AND q.active) AS independent_restrictions
            FROM taska.tenant_invitations i JOIN taska.tenants t ON t.id=i.tenant_id
            JOIN taska.quota_reservations r ON r.tenant_id=i.tenant_id AND r.id=i.reservation_id
            WHERE i.tenant_id=:tenant AND i.id=:invite AND i.token_hash=:hash AND t.lifecycle<>'DELETED'
              AND r.resource='SEAT' AND r.operation_id=i.id
              AND (r.resource_id=i.id OR (i.state='ACCEPTED' AND r.resource_id=i.accepted_by))
            """).bind("tenant", target.tenant()).bind("invite", target.invitation()).bind("hash", target.hash())
        .map((r, m) -> new Admission(r.get("tenant_id", UUID.class), r.get("id", UUID.class),
            r.get("secret_ref", UUID.class), AdministrativeInviters.Sender.from(r), r.get("reservation_id", UUID.class),
            r.get("fence", Long.class), r.get("email_canonical", String.class), r.get("name", String.class),
            r.get("member_role", String.class), r.get("expires_at", OffsetDateTime.class).toInstant(),
            r.get("state", String.class), Boolean.TRUE.equals(r.get("inviter_active", Boolean.class)),
            blockedReasons(r.get("lifecycle", String.class), r.get("independent_restrictions", String[].class)),
            r.get("accepted_by", UUID.class),
            r.get("acceptance_registration_id", UUID.class), r.get("accepted_membership_version", Long.class)))
        .one().switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  private static List<String> blockedReasons(String lifecycle, String[] raw) {
    if ("DELETING".equals(lifecycle)) return List.of("TENANT_DELETING");
    if (!"ACTIVE".equals(lifecycle)) return List.of("TENANT_INACTIVE");
    return ru.taska.capability.CapabilityEvaluator.tenantCommandRestrictions(
            ru.taska.capability.Action.INVITATION_ACCEPT, TenantRestrictions.codes(raw))
        .stream().map(code -> code.name().substring("RESTRICTION_CODE_".length())).sorted().toList();
  }

  private static void requirePending(Admission invite) {
    if (invite.state().equals("ACCEPTED")) throw fail(DomainStatus.ABORTED, "INVALID_STATE");
    if (invite.state().equals("REVOKED") || !invite.inviterActive())
      throw fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND");
    if (invite.state().equals("EXPIRED") || !Instant.now().isBefore(invite.expires()))
      throw fail(DomainStatus.FAILED_PRECONDITION, "INVITATION_EXPIRED");
  }

  private static void requireAcceptable(Admission invite) {
    requirePending(invite);
    if (!invite.blockedReasons().isEmpty()) throw TenantInvitations.restricted(invite.blockedReasons());
  }

  private static Mono<Target> target(String token, String action) {
    return VerifiedTenantContext.current().map(c -> {
      var claims = RpcContextBridge.details(c).getContext();
      if (c.actorId() != null || !action.equals(c.action()) || !Set.of("invitation:accept").equals(c.scopes())
          || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
          || !"api-gateway".equals(claims.getIssuerService()) || !"api-gateway".equals(claims.getServiceIdentity())
          || !"INVITATION_ACCEPTANCE".equals(claims.getServicePurpose()))
        throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
      InvitationTokenAddress parsed;
      try {
        parsed = InvitationTokenAddress.parse(token);
      } catch (IllegalArgumentException error) {
        throw fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
      }
      if (!parsed.tenant().toString().equals(c.tenantId()))
        throw fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND");
      return new Target(parsed.tenant(), parsed.invitation(), InvitationTokens.hash(token));
    });
  }

  private GrpcInvitationAcceptanceSources sources() {
    var current = reads.getIfAvailable();
    if (current == null) throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
    return new GrpcInvitationAcceptanceSources(current);
  }

  private static String mask(String email) {
    int separator = email.lastIndexOf('@');
    return email.substring(0, email.offsetByCodePoints(0, 1)) + "***" + email.substring(separator);
  }

  private static DomainException fail(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }
}
