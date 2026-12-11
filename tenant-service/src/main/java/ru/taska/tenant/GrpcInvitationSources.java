package ru.taska.tenant;

import io.grpc.Status;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.FindInvitationAccountRequest;
import ru.taska.api.b2b.v1.InvitationAccountServiceGrpc;
import ru.taska.api.b2b.v1.InvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationAccountServiceGrpc;
import ru.taska.api.b2b.v1.ReactorInvitationProjectServiceGrpc;
import ru.taska.api.b2b.v1.ValidateInvitationProjectsRequest;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainStatus;

final class GrpcInvitationSources implements TenantInvitations.Sources {
  private static final Logger LOG = LoggerFactory.getLogger(GrpcInvitationSources.class);
  private final ObjectProvider<ManagedDomainReads> sources;

  GrpcInvitationSources(ObjectProvider<ManagedDomainReads> sources) {
    this.sources = sources;
  }

  @Override
  public Mono<Optional<UUID>> account(UUID tenant, String email) {
    return account(tenant, email, null, null);
  }

  Mono<Optional<UUID>> account(UUID tenant, String email, UUID invitation, UUID version) {
    return Mono.defer(() -> {
      var reads = reads();
      return reads.service(
          "membership", "auth-service",
          InvitationAccountServiceGrpc.getFindMethod().getFullMethodName(),
          "findInvitationAccount", tenant, Set.of("invitation:resolve"),
          c -> {
            var request = FindInvitationAccountRequest.newBuilder().setContext(c).setEmail(email);
            if (invitation != null) request.setInvitationId(invitation.toString()).setTokenVersion(version.toString());
            return request.build();
          },
          (q, auth) -> ReactorInvitationAccountServiceGrpc.newReactorStub(reads.channel("auth-service"))
              .withInterceptors(auth).find(q))
          .map(result -> result.hasUserId()
              ? Optional.of(UUID.fromString(result.getUserId())) : Optional.<UUID>empty());
    }).doOnError(error -> LOG.warn("Проверка аккаунта для приглашения недоступна ({})",
        Status.fromThrowable(error).getCode())).onErrorMap(error -> unavailable());
  }

  @Override
  public Mono<Set<UUID>> projects(UUID tenant, List<UUID> projectIds) {
    return Mono.defer(() -> {
      var reads = reads();
      return reads.service(
          "membership", "project-service",
          InvitationProjectServiceGrpc.getValidateMethod().getFullMethodName(),
          "validateInvitationProjects", tenant, Set.of("invitation:projects"),
          c -> ValidateInvitationProjectsRequest.newBuilder().setContext(c)
              .addAllProjectIds(projectIds.stream().map(UUID::toString).toList()).build(),
          (q, auth) -> ReactorInvitationProjectServiceGrpc.newReactorStub(reads.channel("project-service"))
              .withInterceptors(auth).validate(q))
          .map(result -> result.getProjectIdsList().stream().map(UUID::fromString)
              .collect(Collectors.toUnmodifiableSet()));
    }).doOnError(error -> LOG.warn("Проверка проектов для приглашения недоступна ({})",
        Status.fromThrowable(error).getCode())).onErrorMap(error -> unavailable());
  }

  private ManagedDomainReads reads() {
    var reads = sources.getIfAvailable();
    if (reads == null) throw unavailable();
    return reads;
  }

  private static RuntimeException unavailable() {
    return TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "INVITATION_AUTHORITY_UNAVAILABLE");
  }
}
