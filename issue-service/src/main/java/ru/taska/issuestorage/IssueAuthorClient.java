package ru.taska.issuestorage;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.ProjectDirectoryServiceGrpc;
import ru.taska.api.b2b.v1.ProjectProfileRequest;
import ru.taska.api.b2b.v1.ReactorProjectDirectoryServiceGrpc;
import ru.taska.api.common.v1.UserSummaryResponse;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.VerifiedTenantContext;

/**
 * Только текущие профили авторов выбранной страницы; отсутствующие профили не восстанавливаются.
 */
public final class IssueAuthorClient implements TenantIssueSubresourceApi.Authors {
  private final ManagedDomainReads reads;

  public IssueAuthorClient(ManagedDomainReads reads) {
    this.reads = reads;
  }

  public Mono<Map<UUID, UserSummaryResponse>> profiles(List<UUID> ids) {
    if (ids.isEmpty()) return Mono.just(Map.of());
    if (ids.size() > 100)
      return Mono.error(new IllegalArgumentException("BOUNDED_AUTHORS_REQUIRED"));
    return VerifiedTenantContext.current()
        .flatMap(
            c ->
                reads.service(
                    "membership",
                    "auth-service",
                    ProjectDirectoryServiceGrpc.getProfilesMethod().getFullMethodName(),
                    "readProjectProfiles",
                    UUID.fromString(c.tenantId()),
                    Set.of("memberships:read", "profiles:read"),
                    context ->
                        ProjectProfileRequest.newBuilder()
                            .setContext(context)
                            .addAllUserIds(ids.stream().map(UUID::toString).toList())
                            .build(),
                    (q, auth) ->
                        ReactorProjectDirectoryServiceGrpc.newReactorStub(
                                reads.channel("auth-service"))
                            .withInterceptors(auth)
                            .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                            .profiles(q)))
        .map(
            response -> {
              Map<UUID, UserSummaryResponse> result = new HashMap<>();
              for (var row : response.getItemsList()) {
                UUID id = TenantIssueMetadataApi.id(row.getUserId());
                if (!ids.contains(id)
                    || result.put(
                            id,
                            UserSummaryResponse.newBuilder()
                                .setId(id.toString())
                                .setDisplayName(row.getDisplayName())
                                .build())
                        != null)
                  throw new DomainException(DomainStatus.UNAVAILABLE, "INVALID_AUTHOR_AUTHORITY");
              }
              return Map.copyOf(result);
            });
  }
}
