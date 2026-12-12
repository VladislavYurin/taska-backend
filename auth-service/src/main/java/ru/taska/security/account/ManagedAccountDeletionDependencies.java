package ru.taska.security.account;

import java.util.*;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class ManagedAccountDeletionDependencies implements AccountDeletionDependencies {
  private final ObjectProvider<ManagedDomainReads> provider;

  public ManagedAccountDeletionDependencies(ObjectProvider<ManagedDomainReads> provider) {
    this.provider = provider;
  }

  private ManagedDomainReads reads() {
    var r = provider.getIfAvailable();
    if (r == null) throw EmailChangeStore.error("DEPENDENCY_UNAVAILABLE");
    return r;
  }

  private Mono<String> tenant(UUID user, UUID operation, boolean close) {
    return Mono.defer(
        () -> {
          var r = reads();
          return r.service(
                  "ACCOUNT_SECURITY",
                  "tenant-service",
                  close
                      ? AccountOffboardingServiceGrpc.getCloseAdmissionMethod().getFullMethodName()
                      : AccountOffboardingServiceGrpc.getPrerequisitesMethod().getFullMethodName(),
                  close ? "closeAccountAdmission" : "getAccountOffboardingPrerequisites",
                  null,
                  Set.of("account-security:offboard"),
                  c ->
                      AccountOffboardingRequest.newBuilder()
                          .setContext(c)
                          .setUserId(user.toString())
                          .setOperationId(operation == null ? "" : operation.toString())
                          .build(),
                  (q, a) -> {
                    var stub =
                        ReactorAccountOffboardingServiceGrpc.newReactorStub(
                                r.channel("tenant-service"))
                            .withDeadlineAfter(10, TimeUnit.SECONDS)
                            .withInterceptors(a);
                    return close ? stub.closeAdmission(q) : stub.prerequisites(q);
                  })
              .map(AccountDeletionPrerequisites::getJson);
        });
  }

  public Mono<String> prerequisites(UUID user) {
    return tenant(user, null, false);
  }

  public Mono<String> close(UUID user, UUID operation) {
    return tenant(user, operation, true);
  }

  public Mono<Void> release(UUID user, UUID operation) {
    return Mono.defer(
        () -> {
          var r = reads();
          return r.service(
                  "ACCOUNT_SECURITY",
                  "tenant-service",
                  AccountOffboardingServiceGrpc.getReleaseAdmissionMethod().getFullMethodName(),
                  "releaseAccountAdmission",
                  null,
                  Set.of("account-security:offboard"),
                  c ->
                      AccountOffboardingRequest.newBuilder()
                          .setContext(c)
                          .setUserId(user.toString())
                          .setOperationId(operation.toString())
                          .build(),
                  (q, a) ->
                      ReactorAccountOffboardingServiceGrpc.newReactorStub(
                              r.channel("tenant-service"))
                          .withDeadlineAfter(10, TimeUnit.SECONDS)
                          .withInterceptors(a)
                          .releaseAdmission(q))
              .then();
        });
  }

  @Override
  public Mono<AccountCleanupResult> advance(UUID user, UUID operation, UUID acknowledged) {
    return Mono.defer(
        () -> {
          var r = reads();
          return r.service(
              "ACCOUNT_SECURITY",
              "tenant-service",
              AccountOffboardingServiceGrpc.getAdvanceCleanupMethod().getFullMethodName(),
              "advanceAccountCleanup",
              null,
              Set.of("account-security:offboard"),
              true,
              c -> {
                var q =
                    AccountCleanupRequest.newBuilder()
                        .setContext(c)
                        .setUserId(user.toString())
                        .setOperationId(operation.toString());
                if (acknowledged != null) q.setAcknowledgedTenantId(acknowledged.toString());
                return q.build();
              },
              (q, a) ->
                  ReactorAccountOffboardingServiceGrpc.newReactorStub(r.channel("tenant-service"))
                      .withDeadlineAfter(4, TimeUnit.SECONDS)
                      .withInterceptors(a)
                      .advanceCleanup(q));
        });
  }

  @Override
  public Mono<Void> clearAssignments(UUID user, UUID operation, UUID tenant) {
    return Mono.defer(
        () -> {
          var r = reads();
          return r.service(
                  "ACCOUNT_SECURITY",
                  "issue-service",
                  AssignmentCleanupServiceGrpc.getClearAssignmentsMethod().getFullMethodName(),
                  "clearAccountAssignments",
                  tenant,
                  Set.of("account-security:offboard"),
                  true,
                  c ->
                      AccountCleanupRequest.newBuilder()
                          .setContext(c)
                          .setUserId(user.toString())
                          .setOperationId(operation.toString())
                          .build(),
                  (q, a) ->
                      ReactorAssignmentCleanupServiceGrpc.newReactorStub(r.channel("issue-service"))
                          .withDeadlineAfter(4, TimeUnit.SECONDS)
                          .withInterceptors(a)
                          .clearAssignments(q))
              .switchIfEmpty(Mono.error(EmailChangeStore.error("DEPENDENCY_UNAVAILABLE")))
              .then();
        });
  }

  public Mono<AccountDeletionChannels> channels(UUID user) {
    return Mono.defer(
        () -> {
          var r = reads();
          return r.service(
              "ACCOUNT_SECURITY",
              "notification-service",
              AccountDeletionChannelsServiceGrpc.getReadMethod().getFullMethodName(),
              "getAccountDeletionChannels",
              null,
              Set.of("account-security:channels"),
              c ->
                  AccountDeletionChannelsRequest.newBuilder()
                      .setContext(c)
                      .setUserId(user.toString())
                      .build(),
              (q, a) ->
                  ReactorAccountDeletionChannelsServiceGrpc.newReactorStub(
                          r.channel("notification-service"))
                      .withDeadlineAfter(5, TimeUnit.SECONDS)
                      .withInterceptors(a)
                      .read(q));
        });
  }
}
