package ru.taska.security.directory;

import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.ProjectProfileFacets;
import ru.taska.api.b2b.v1.ProjectProfileRequest;
import ru.taska.api.b2b.v1.ReactorProjectDirectoryServiceGrpc;
import ru.taska.api.project.v1.ProjectMemberDetailsResponse;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/**
 * Ограниченный каталог текущих профилей для проектов и авторов записей; глобальный поиск закрыт.
 */
@GrpcService
@Profile("tenant-storage")
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
public class ProjectDirectoryRpc
    extends ReactorProjectDirectoryServiceGrpc.ProjectDirectoryServiceImplBase {
  private final DatabaseClient db;
  private final ManagedDomainReads reads;

  public ProjectDirectoryRpc(DatabaseClient db, ManagedDomainReads reads) {
    this.db = db;
    this.reads = reads;
  }

  @Override
  public Mono<ProjectProfileFacets> profiles(Mono<ProjectProfileRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    VerifiedTenantContext.current()
                        .flatMap(
                            c -> {
                              var claim = RpcContextBridge.details(c).getContext();
                              if (claim.getCredentialKind()
                                      != CredentialKind.CREDENTIAL_KIND_SERVICE
                                  || !Set.of("project-service", "issue-service")
                                      .contains(claim.getServiceIdentity())
                                  || !claim.getServicePurpose().equals("membership")
                                  || !c.scopes()
                                      .containsAll(Set.of("memberships:read", "profiles:read")))
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED,
                                        "Project directory authority required"));
                              if (q.getUserIdsCount() < 1 || q.getUserIdsCount() > 100)
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.INVALID_ARGUMENT, "Bounded IDs required"));
                              var ids =
                                  q.getUserIdsList().stream()
                                      .map(ProjectDirectoryRpc::id)
                                      .distinct()
                                      .toList();
                              if (ids.isEmpty() || ids.size() > 100)
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.INVALID_ARGUMENT, "Bounded IDs required"));
                              return reads
                                  .memberships(UUID.fromString(c.tenantId()), ids)
                                  .flatMap(
                                      batch -> {
                                        return resolve(
                                            batch,
                                            Set.copyOf(ids),
                                            claim.getServiceIdentity().equals("project-service"));
                                      });
                            })))
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  private static UUID id(String text) {
    try {
      var id = UUID.fromString(text);
      if (!id.toString().equals(text)) throw new IllegalArgumentException();
      return id;
    } catch (RuntimeException e) {
      throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Canonical UUID required");
    }
  }

  Mono<ProjectProfileFacets> resolve(
      ru.taska.api.b2b.v1.MembershipValidationBatch batch,
      Set<UUID> requested,
      boolean includeEmail) {
    var found = new java.util.HashSet<UUID>();
    var active = new java.util.HashSet<UUID>();
    for (var entry : batch.getItemsList()) {
      UUID user = id(entry.getUserId());
      if (!requested.contains(user) || !entry.getFound() || !entry.hasMembership()) continue;
      found.add(user);
      if (entry.getMembership().getState() == Membership.StateValue.STATE_ACTIVE) active.add(user);
    }
    if (found.isEmpty()) return Mono.just(ProjectProfileFacets.getDefaultInstance());
    return db.sql(
            """
            SELECT id,account_deleted_at IS NOT NULL AS deleted,
              CASE WHEN account_deleted_at IS NULL THEN display_name END AS display_name,
              CASE WHEN account_deleted_at IS NULL AND :mail THEN email END AS email
            FROM taska.users WHERE id IN (:ids) AND (status='ACTIVE' OR account_deleted_at IS NOT NULL)
            ORDER BY id
            """)
        .bind("ids", found)
        .bind("mail", includeEmail)
        .map(
            (row, metadata) -> {
              UUID user = row.get("id", UUID.class);
              boolean deleted = Boolean.TRUE.equals(row.get("deleted", Boolean.class));
              var profile = ProjectMemberDetailsResponse.newBuilder().setUserId(user.toString());
              if (deleted) return profile.setDisplayName("Удалённый пользователь").setDeleted(true).build();
              if (!active.contains(user)) return ProjectMemberDetailsResponse.getDefaultInstance();
              if (includeEmail) profile.setEmail(row.get("email", String.class));
              return profile.setDisplayName(row.get("display_name", String.class)).build();
            })
        .all()
        .filter(profile -> !profile.getUserId().isEmpty())
        .collectList()
        .map(all -> ProjectProfileFacets.newBuilder().addAllItems(all).build());
  }
}
