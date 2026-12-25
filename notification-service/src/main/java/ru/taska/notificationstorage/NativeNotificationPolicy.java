package ru.taska.notificationstorage;

import io.grpc.Status;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.NotificationContact;
import ru.taska.api.b2b.v1.NotificationContactRequest;
import ru.taska.api.b2b.v1.NotificationContactServiceGrpc;
import ru.taska.api.b2b.v1.PlanTermsOwnerRequest;
import ru.taska.api.b2b.v1.PlanTermsOwnerServiceGrpc;
import ru.taska.api.b2b.v1.ProjectNotificationScopesRequest;
import ru.taska.api.b2b.v1.ProjectRecipientServiceGrpc;
import ru.taska.api.b2b.v1.ProjectRecipientsRequest;
import ru.taska.api.b2b.v1.ReactorNotificationContactServiceGrpc;
import ru.taska.api.b2b.v1.ReactorPlanTermsOwnerServiceGrpc;
import ru.taska.api.b2b.v1.ReactorProjectRecipientServiceGrpc;
import ru.taska.api.b2b.v1.Tenant;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.PlanTermsAuthority;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Текущие факты actor, scope и получателя. Решения о доступе не кэшируются. */
@Component
@Profile("tenant-storage")
public class NativeNotificationPolicy {
  public record Principal(
      VerifiedTenantContext context, UUID user, UUID tenant, boolean owner, Instant until) {
    public void check() {
      if (!Instant.now().isBefore(until)) throw unavailable();
    }
  }

  private final TenantDecisionFacts facts;
  private final ManagedDomainReads reads;
  private final PlatformConfigurationSnapshotCache configuration;

  public NativeNotificationPolicy(TenantDecisionFacts facts, ManagedDomainReads reads) {
    this.facts = facts;
    this.reads = reads;
    configuration =
        new PlatformConfigurationSnapshotCache(
            reads::configuration,
            (c, e) -> Mono.just(false),
            Clock.systemUTC(),
            Duration.ofSeconds(30));
  }

  public Mono<Principal> self(UUID user, String scope, boolean tenantRequired) {
    return VerifiedTenantContext.current()
        .onErrorMap(
            IllegalStateException.class,
            e -> new DomainException(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"))
        .flatMap(
            c -> {
              if (!user.toString().equals(c.actorId()))
                return Mono.error(
                    new DomainException(DomainStatus.PERMISSION_DENIED, "SELF_ACTOR_MISMATCH"));
              if (tenantRequired && c.tenantId() == null)
                return Mono.error(
                    new DomainException(DomainStatus.PERMISSION_DENIED, "TENANT_SCOPE_REQUIRED"));
              var kind = RpcContextBridge.details(c).getContext().getCredentialKind();
              if (!tenantRequired
                  && kind != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                  && kind != CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                return Mono.error(
                    new DomainException(
                        DomainStatus.PERMISSION_DENIED, "WEB_ACCOUNT_SESSION_REQUIRED"));
              String expectedScope =
                  tenantRequired || kind == CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                      ? scope
                      : "account:" + scope;
              if (!c.scopes().contains(expectedScope))
                return Mono.error(
                    new DomainException(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
              return facts
                  .actor(c)
                  .flatMap(
                      actor -> {
                        Instant expiry = Instant.parse(actor.getExpiresAt()),
                            shortExpiry = Instant.now().plusSeconds(5);
                        Instant until = expiry.isBefore(shortExpiry) ? expiry : shortExpiry;
                        if (!tenantRequired)
                          return Mono.just(new Principal(c, user, null, false, until));
                        return reads.actorMembershipForSelectedWebOperation(c, scope)
                            .onErrorMap(ManagedDomainReads.MembershipRequiredException.class,
                                failure -> new DomainException(DomainStatus.PERMISSION_DENIED,
                                    failure.getMessage(), Map.of("code", "MEMBERSHIP_INACTIVE")))
                            .map(
                                batch -> {
                                  if (batch.getTenantLifecycle()
                                      != Tenant.LifecycleValue.LIFECYCLE_ACTIVE)
                                    throw new DomainException(
                                        DomainStatus.PERMISSION_DENIED, "TENANT_UNAVAILABLE");
                                  return new Principal(
                                      c,
                                      user,
                                      UUID.fromString(c.tenantId()),
                                      batch.getItems(0).getMembership().getIsOwner(),
                                      until);
                                });
                      });
            });
  }

  public Mono<PlatformConfigurationSnapshotCache.Lease> flags() {
    return configuration.resolve(PlatformConfigurationSnapshotCache.Use.ADMISSION);
  }

  public Mono<NotificationContact> contact(UUID user) {
    return reads
        .service(
            "NOTIFICATION_CONTACT",
            "auth-service",
            NotificationContactServiceGrpc.getReadMethod().getFullMethodName(),
            "readNotificationContact",
            null,
            Set.of("notifications:contact"),
            c ->
                NotificationContactRequest.newBuilder()
                    .setContext(c)
                    .setUserId(user.toString())
                    .build(),
            (q, auth) ->
                ReactorNotificationContactServiceGrpc.newReactorStub(reads.channel("auth-service"))
                    .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                    .withInterceptors(auth)
                    .read(q))
        .map(
            reply -> {
              if (!user.toString().equals(reply.getUserId())
                  || reply.getFound()
                      && (reply.getEmail().isBlank()
                          || reply.getEmail().length() > 320
                          || !positive(reply.getContactVersion()))) throw unavailable();
              return reply;
            })
        .onErrorMap(error -> unavailable());
  }

  public Mono<Set<UUID>> visibleProjects(Principal principal, Collection<UUID> projects) {
    principal.check();
    return Flux.fromIterable(new LinkedHashSet<>(projects))
        .buffer(100)
        .concatMap(
            ids ->
                reads
                    .service(
                        "membership",
                        "project-service",
                        ProjectRecipientServiceGrpc.getScopeMethod().getFullMethodName(),
                        "notificationProjectScopes",
                        principal.tenant(),
                        Set.of("memberships:read", "profiles:read"),
                        c ->
                            ProjectNotificationScopesRequest.newBuilder()
                                .setContext(c)
                                .setUserId(principal.user().toString())
                                .addAllProjectIds(ids.stream().map(UUID::toString).toList())
                                .build(),
                        (q, auth) ->
                            ReactorProjectRecipientServiceGrpc.newReactorStub(
                                    reads.channel("project-service"))
                                .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                                .withInterceptors(auth)
                                .scope(q))
                    .map(reply -> subset(ids, reply.getProjectIdsList())))
        .flatMapIterable(ids -> ids)
        .collect(java.util.stream.Collectors.toUnmodifiableSet())
        .doOnNext(ids -> principal.check())
        .onErrorMap(error -> unavailable());
  }

  public Mono<Set<UUID>> recipients(UUID tenant, UUID project, Collection<UUID> users) {
    return Flux.fromIterable(new LinkedHashSet<>(users))
        .buffer(100)
        .concatMap(
            ids ->
                reads
                    .service(
                        "membership",
                        "project-service",
                        ProjectRecipientServiceGrpc.getCheckMethod().getFullMethodName(),
                        "checkProjectRecipients",
                        tenant,
                        Set.of("memberships:read", "profiles:read"),
                        c ->
                            ProjectRecipientsRequest.newBuilder()
                                .setContext(c)
                                .setProjectId(project.toString())
                                .addAllUserIds(ids.stream().map(UUID::toString).toList())
                                .setContentRead(true)
                                .build(),
                        (q, auth) ->
                            ReactorProjectRecipientServiceGrpc.newReactorStub(
                                    reads.channel("project-service"))
                                .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                                .withInterceptors(auth)
                                .check(q))
                    .map(reply -> subset(ids, reply.getUserIdsList())))
        .flatMapIterable(ids -> ids)
        .collect(java.util.stream.Collectors.toUnmodifiableSet())
        .onErrorMap(error -> unavailable());
  }

  public Mono<Boolean> owner(UUID tenant, UUID user) {
    return ownerCompany(tenant, user).hasElement();
  }

  Mono<String> ownerCompany(UUID tenant, UUID user) {
    return reads
        .memberships(tenant, List.of(user))
        .filter(
            batch -> {
              var member = batch.getItems(0);
              return member.getFound()
                  && member.hasMembership()
                  && member.getMembership().getIsOwner()
                  && member.getMembership().getState() == Membership.StateValue.STATE_ACTIVE
                  && batch.getTenantLifecycle() != Tenant.LifecycleValue.LIFECYCLE_DELETED;
            })
        .map(MembershipValidationBatch::getTenantName)
        .onErrorMap(error -> unavailable());
  }

  Mono<String> projectMailCompany(UUID tenant, UUID user) {
    return reads
        .memberships(tenant, List.of(user))
        .timeout(Duration.ofSeconds(1))
        .switchIfEmpty(Mono.error(unavailable()))
        .flatMap(batch -> {
          var member = batch.getItems(0);
          if (!member.hasMembership()
              || member.getMembership().getState() != Membership.StateValue.STATE_ACTIVE
              || batch.getTenantLifecycle() != Tenant.LifecycleValue.LIFECYCLE_ACTIVE) {
            return Mono.empty();
          }
          return Mono.just(batch.getTenantName());
        })
        .onErrorResume(error -> {
          // Первичная БД возвращает NOT_FOUND для отсутствующей или удалённой компании.
          if (Status.fromThrowable(error).getCode() == Status.Code.NOT_FOUND) return Mono.empty();
          // Сбой чтения имени не отменяет проверенный ранее доступ к проектному письму.
          return Mono.just("");
        });
  }

  public record CurrentOwner(UUID user, Instant until) {}

  public Mono<CurrentOwner> currentTermsOwner(UUID tenant) {
    return reads
        .service(
            "BILLING_PLAN_TERMS",
            "tenant-service",
            PlanTermsOwnerServiceGrpc.getGetOwnerMethod().getFullMethodName(),
            "getPlanTermsOwner",
            tenant,
            Set.of("notifications:owner"),
            c ->
                PlanTermsOwnerRequest.newBuilder()
                    .setContext(c)
                    .setTenantId(tenant.toString())
                    .build(),
            (q, auth) ->
                ReactorPlanTermsOwnerServiceGrpc.newReactorStub(reads.channel("tenant-service"))
                    .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                    .withInterceptors(auth)
                    .getOwner(q))
        .map(
            reply -> {
              UUID owner = PlanTermsAuthority.uuid(reply.getOwnerId());
              Instant until = Instant.parse(reply.getValidUntil());
              Instant now = Instant.now();
              if (!tenant.toString().equals(reply.getTenantId())
                  || !positive(reply.getOwnerVersion())
                  || reply.getLifecycle() == Tenant.LifecycleValue.LIFECYCLE_UNSPECIFIED
                  || reply.getLifecycle() == Tenant.LifecycleValue.LIFECYCLE_DELETED
                  || !now.isBefore(until)
                  || until.isAfter(now.plusSeconds(5))) throw unavailable();
              return new CurrentOwner(owner, until);
            })
        .onErrorMap(error -> unavailable());
  }

  static Set<UUID> subset(Collection<UUID> requested, List<String> response) {
    var result = new HashSet<UUID>();
    for (String text : response) {
      var id = UUID.fromString(text);
      if (!id.toString().equals(text) || !requested.contains(id) || !result.add(id))
        throw unavailable();
    }
    return Set.copyOf(result);
  }

  static boolean positive(String value) {
    try {
      return value.matches("[1-9][0-9]{0,18}") && Long.parseLong(value) > 0;
    } catch (RuntimeException error) {
      return false;
    }
  }

  public static DomainException unavailable() {
    return new DomainException(
        DomainStatus.UNAVAILABLE,
        "NOTIFICATION_AUTHORITY_UNAVAILABLE",
        Map.of("code", "DEPENDENCY_UNAVAILABLE"));
  }
}
