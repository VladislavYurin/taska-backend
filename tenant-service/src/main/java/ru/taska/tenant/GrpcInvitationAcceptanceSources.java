package ru.taska.tenant;

import io.grpc.Status;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AcceptTenantInvitationRpcRequest;
import ru.taska.api.b2b.v1.ActivateInvitationAccountRequest;
import ru.taska.api.b2b.v1.ApplyInvitationProjectGrantRequest;
import ru.taska.api.b2b.v1.ApplyInvitationProjectGrantResult;
import ru.taska.api.b2b.v1.InvitationInvitee;
import ru.taska.api.b2b.v1.InvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.InvitationRegistrationGrant;
import ru.taska.api.b2b.v1.InvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.ProjectGrant;
import ru.taska.api.b2b.v1.ReactorInvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.ResolveInvitationInviteeRequest;
import ru.taska.api.b2b.v1.StageInvitationRegistrationRequest;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

final class GrpcInvitationAcceptanceSources {
  private static final String PURPOSE = "INVITATION_ACCEPTANCE";
  private static final Set<String> SCOPE = Set.of("invitation:accept");
  private static final String AUTH = "auth-service";
  private static final String PROJECTS = "project-service";
  private final ManagedDomainReads reads;

  GrpcInvitationAcceptanceSources(ManagedDomainReads reads) {
    this.reads = reads;
  }

  Mono<InvitationRegistrationGrant> stage(UUID tenant, UUID invite, UUID version, String email,
      Instant deadline) {
    return reads.service(PURPOSE, AUTH,
        InvitationRegistrationServiceGrpc.getStageMethod().getFullMethodName(),
        "stageInvitationRegistration", tenant, SCOPE, true,
        context -> StageInvitationRegistrationRequest.newBuilder().setContext(context)
            .setInvitationId(invite.toString()).setTokenVersion(version.toString())
            .setRecipientEmail(email).setExpiresAt(deadline.toString()).build(),
        (q, auth) -> ReactorInvitationRegistrationServiceGrpc.newReactorStub(reads.channel(AUTH))
            .withInterceptors(auth).stage(q));
  }

  Mono<InvitationInvitee> resolve(UUID tenant, UUID invite, UUID version, String email,
      AcceptTenantInvitationRpcRequest proof) {
    return reads.service(PURPOSE, AUTH,
        InvitationRegistrationServiceGrpc.getResolveInviteeMethod().getFullMethodName(),
        "resolveInvitationInvitee", tenant, SCOPE,
        context -> {
          var request = ResolveInvitationInviteeRequest.newBuilder().setContext(context)
              .setInvitationId(invite.toString()).setTokenVersion(version.toString()).setRecipientEmail(email);
          return switch (proof.getProofCase()) {
            case WEB_SESSION -> request.setWebSession(proof.getWebSession()).build();
            case REGISTRATION_GRANT_ID -> request.setRegistrationGrantId(proof.getRegistrationGrantId()).build();
            case PROOF_NOT_SET -> request.build();
          };
        },
        (q, auth) -> ReactorInvitationRegistrationServiceGrpc.newReactorStub(reads.channel(AUTH))
            .withInterceptors(auth).resolveInvitee(q));
  }

  Mono<InvitationInvitee> activate(UUID tenant, UUID invite, UUID grant, UUID invitee) {
    return reads.service(PURPOSE, AUTH,
        InvitationRegistrationServiceGrpc.getActivateMethod().getFullMethodName(),
        "activateInvitationAccount", tenant, SCOPE, true,
        context -> ActivateInvitationAccountRequest.newBuilder().setContext(context)
            .setInvitationId(invite.toString()).setGrantId(grant.toString()).setUserId(invitee.toString())
            .build(),
        (q, auth) -> ReactorInvitationRegistrationServiceGrpc.newReactorStub(reads.channel(AUTH))
            .withInterceptors(auth).activate(q)).onErrorMap(GrpcInvitationAcceptanceSources::unavailable);
  }

  Mono<ApplyInvitationProjectGrantResult> apply(UUID tenant, UUID invite, UUID user, UUID inviter,
      long membershipVersion, ProjectGrant grant) {
    return reads.service(PURPOSE, PROJECTS,
        InvitationProjectServiceGrpc.getApplyGrantMethod().getFullMethodName(),
        "applyInvitationProjectGrant", tenant, SCOPE, true,
        context -> ApplyInvitationProjectGrantRequest.newBuilder().setContext(context)
            .setInvitationId(invite.toString()).setUserId(user.toString()).setInviterId(inviter.toString())
            .setMembershipVersion(Long.toString(membershipVersion)).setGrant(grant).build(),
        (q, auth) -> ReactorInvitationProjectServiceGrpc.newReactorStub(reads.channel(PROJECTS))
            .withInterceptors(auth).applyGrant(q)).onErrorMap(GrpcInvitationAcceptanceSources::unavailable);
  }

  private static Throwable unavailable(Throwable error) {
    return switch (Status.fromThrowable(error).getCode()) {
      case UNKNOWN, INTERNAL, UNAVAILABLE, UNIMPLEMENTED, DEADLINE_EXCEEDED ->
          new DomainException(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE",
              Map.of("code", "DEPENDENCY_UNAVAILABLE"));
      default -> error;
    };
  }
}
