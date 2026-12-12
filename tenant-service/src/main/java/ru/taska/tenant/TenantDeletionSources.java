package ru.taska.tenant;

import java.util.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.entitlement.EntitlementProjection;

class TenantDeletionSources {
  private final ManagedDomainReads reads;

  TenantDeletionSources(ManagedDomainReads reads) {
    this.reads = reads;
  }

  Mono<Entitlement> financial(UUID tenant) {
    return reads.entitlement(tenant, 0).map(EntitlementProjection::validate);
  }

  Mono<ConfirmationChallenge> start(UUID tenant, TenantConfirmationRequest request) {
    return reads.service(
        "ACCOUNT_SECURITY",
        "auth-service",
        TenantConfirmationServiceGrpc.getStartMethod().getFullMethodName(),
        "startTenantConfirmation",
        tenant,
        Set.of("tenant:confirm"),
        true,
        ctx -> request.toBuilder().setContext(ctx).build(),
        (q, auth) ->
            ReactorTenantConfirmationServiceGrpc.newReactorStub(reads.channel("auth-service"))
                .withInterceptors(auth)
                .start(q));
  }

  Mono<Boolean> consume(UUID tenant, TenantConfirmationRequest request) {
    return reads
        .service(
            "ACCOUNT_SECURITY",
            "auth-service",
            TenantConfirmationServiceGrpc.getConsumeMethod().getFullMethodName(),
            "consumeTenantConfirmation",
            tenant,
            Set.of("tenant:confirm"),
            true,
            ctx -> request.toBuilder().setContext(ctx).build(),
            (q, auth) ->
                ReactorTenantConfirmationServiceGrpc.newReactorStub(reads.channel("auth-service"))
                    .withInterceptors(auth)
                    .consume(q))
        .map(TenantConfirmationResult::getAccepted);
  }

  Mono<TenantBillingClosureResult> stop(UUID tenant, UUID operation) {
    return reads.service(
        "TENANT_CLEANUP",
        "billing-service",
        TenantBillingClosureServiceGrpc.getStopRenewalMethod().getFullMethodName(),
        "stopTenantRenewal",
        tenant,
        Set.of("tenant:close"),
        true,
        ctx ->
            TenantBillingClosureRequest.newBuilder()
                .setContext(ctx)
                .setOperationId(operation.toString())
                .build(),
        (q, auth) ->
            ReactorTenantBillingClosureServiceGrpc.newReactorStub(reads.channel("billing-service"))
                .withInterceptors(auth)
                .stopRenewal(q));
  }
}
