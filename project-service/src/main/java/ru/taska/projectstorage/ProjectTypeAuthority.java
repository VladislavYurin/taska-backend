package ru.taska.projectstorage;

import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.registry.v1.SavedTypeOperationAuthority;
import ru.taska.capability.TypeOperationAuthority;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Неизменяемые поколения из БД владельца, без подстановки текущего grant или пользователя. */
final class ProjectTypeAuthority {
  private ProjectTypeAuthority() {}

  static Mono<SavedTypeOperationAuthority> proof(
      TenantProjectStore.Session s, UUID project, UUID operation, UUID actor) {
    return ru.taska.security.tenant.VerifiedTenantContext.current()
        .flatMap(
            c ->
                s.operationAuthority(project, operation)
                    .switchIfEmpty(Mono.error(corrupt()))
                    .map(
                        authority -> {
                          var result =
                              SavedTypeOperationAuthority.newBuilder()
                                  .setActorUserId(actor.toString())
                                  .setTenantId(c.tenantId())
                                  .setProjectId(project.toString())
                                  .setOperationId(operation.toString())
                                  .setActorAuthVersion(Long.toString(authority.actorVersion()))
                                  .setMembershipVersion(
                                      Long.toString(authority.membershipVersion()))
                                  .setOperationFence(authority.fence());
                          if (authority.grantId() != null) {
                            if (authority.grantVersion() == null) throw corrupt();
                            result
                                .setGrantId(authority.grantId().toString())
                                .setGrantGeneration(Long.toString(authority.grantVersion()));
                          }
                          var proof = result.build();
                          TypeOperationAuthority.validate(proof);
                          return proof;
                        }));
  }

  private static DomainException corrupt() {
    return new DomainException(DomainStatus.DATA_LOSS, "TYPE_OPERATION_PROOF_INVALID");
  }
}
