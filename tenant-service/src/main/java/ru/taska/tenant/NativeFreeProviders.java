package ru.taska.tenant;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.exception.*;
import ru.taska.security.tenant.AccountSecurityAuthority;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.tenant.FreeEligibilityDependencies.*;

/** Explicitly enabled primary reads. No email from a command, caller or historical receipt. */
final class NativeFreeProviders {
  private NativeFreeProviders() {}

  static DomainException policy() {
    return TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "POLICY_NOT_CONFIGURED");
  }

  static DomainException unavailable() {
    return TenantRegistryService.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
  }

  static Mono<ConfirmedEmail> confirmed(DatabaseClient db, ManagedDomainReads reads, UUID actor) {
    if (reads == null) return Mono.error(unavailable());
    return VerifiedTenantContext.current()
        .flatMap(
            current -> {
              // In TAS-494 next_account_cleanup already bound the exact actor and operation.
              // Check the private purpose before constructing even a local query.
              if ("advanceAccountCleanup".equals(current.action()))
                return AccountSecurityAuthority.require(
                        "auth-service", "advanceAccountCleanup", "account-security:offboard")
                    .then(
                        Mono.defer(
                            () ->
                                db.sql("SELECT taska.account_admission_closed(:user) AS closed")
                                    .bind("user", actor)
                                    .map(
                                        (r, m) ->
                                            Boolean.TRUE.equals(r.get("closed", Boolean.class)))
                                    .one()))
                    .filter(Boolean::booleanValue)
                    .switchIfEmpty(Mono.error(policy()));
              if ("admitFreeTenant".equals(current.action())
                  || (Set.of("createTenant", "getTenantCreationOptions").contains(current.action())
                      && actor.toString().equals(current.actorId())
                      && current.tenantId() == null)) return Mono.just(false);
              return Mono.error(policy());
            })
        .flatMap(
            cleanup ->
                reads.service(
                    cleanup ? "FREE_MINIMIZATION" : "FREE_ELIGIBILITY",
                    "auth-service",
                    FreeIdentityServiceGrpc.getReadFreeIdentityMethod().getFullMethodName(),
                    "readFreeIdentity",
                    null,
                    Set.of(cleanup ? "free:minimize" : "free:identity"),
                    context ->
                        FreeIdentityRequest.newBuilder()
                            .setContext(context)
                            .setUserId(actor.toString())
                            .build(),
                    (q, auth) ->
                        ReactorFreeIdentityServiceGrpc.newReactorStub(reads.channel("auth-service"))
                            .withInterceptors(auth)
                            .readFreeIdentity(q)))
        .onErrorMap(
            e ->
                io.grpc.Status.fromThrowable(e).getCode() == io.grpc.Status.Code.FAILED_PRECONDITION
                    ? TenantRegistryService.fail(
                        DomainStatus.FAILED_PRECONDITION, "CONFIRMATION_REQUIRED")
                    : unavailable())
        .switchIfEmpty(Mono.error(unavailable()))
        .map(
            proof -> {
              if (!actor.toString().equals(proof.getUserId())
                  || !"AUTH_EMAIL_V1".equals(proof.getCanonicalizationVersion())) throw policy();
              return new ConfirmedEmail(
                  actor, proof.getCanonicalEmail(), proof.getCanonicalizationVersion());
            });
  }

  static Mono<List<PlanVersion>> published(ManagedDomainReads reads) {
    if (reads == null) return Mono.error(unavailable());
    return reads
        .service(
            "billing",
            "billing-service",
            BillingServiceGrpc.getListBillingPlansMethod().getFullMethodName(),
            "listBillingPlans",
            null,
            Set.of("read", "catalog:resolve"),
            c ->
                ListBillingPlansRpcRequest.newBuilder()
                    .setContext(c)
                    .setPage(PageRequest.newBuilder().setLimit(100))
                    .build(),
            (q, auth) ->
                ReactorBillingServiceGrpc.newReactorStub(reads.channel("billing-service"))
                    .withInterceptors(auth)
                    .listBillingPlans(q))
        .onErrorMap(e -> unavailable())
        .switchIfEmpty(Mono.error(unavailable()))
        .map(
            page -> {
              if (page.hasNextCursor()) throw policy();
              return List.copyOf(page.getItemsList());
            });
  }

  // Only a mounted operator assessment can supply the dates. No startup or first-use approval.
  static Mono<PurposeAssessment> assessment(String file, Clock clock) {
    return Mono.fromCallable(
            () -> {
              Path path = Path.of(file);
              if (!path.isAbsolute() || !Files.isRegularFile(path) || Files.size(path) > 1024)
                throw policy();
              var fields = new HashMap<String, String>();
              for (String line : Files.readAllLines(path)) {
                int at = line.indexOf('=');
                if (at <= 0
                    || fields.putIfAbsent(line.substring(0, at), line.substring(at + 1)) != null)
                  throw policy();
              }
              if (!fields.keySet().equals(Set.of("purpose", "version", "approvedAt", "validUntil"))
                  || !"FREE_ELIGIBILITY".equals(fields.get("purpose"))
                  || !fields.get("version").matches("[A-Za-z0-9._:-]{1,120}")) throw policy();
              var approved = Instant.parse(fields.get("approvedAt"));
              var until = Instant.parse(fields.get("validUntil"));
              var now = clock.instant();
              if (approved.isAfter(now)
                  || !until.isAfter(now)
                  || until.getNano() % 1000 != 0
                  || until.isAfter(approved.atOffset(ZoneOffset.UTC).plusYears(1).toInstant()))
                throw policy();
              return new PurposeAssessment(fields.get("version"), approved, until);
            })
        .subscribeOn(Schedulers.boundedElastic())
        .timeout(Duration.ofSeconds(2))
        .onErrorMap(error -> policy());
  }
}
