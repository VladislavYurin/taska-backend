package ru.taska.tenant;

import java.time.Instant;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
public class PlanTermsOwnerRpc
    extends ReactorPlanTermsOwnerServiceGrpc.PlanTermsOwnerServiceImplBase {
  private final TenantTransactionExecutor tx;

  public PlanTermsOwnerRpc(TenantTransactionExecutor tx) {
    this.tx = tx;
  }

  @Override
  public Mono<PlanTermsOwner> getOwner(Mono<PlanTermsOwnerRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q -> {
                  var tenant = PlanTermsAuthority.uuid(q.getTenantId());
                  return PlanTermsAuthority.require(
                          "notification-service",
                          "getPlanTermsOwner",
                          "notifications:owner",
                          tenant)
                      .flatMap(
                          v -> {
                            Instant contextEnd =
                                Instant.parse(
                                    RpcContextBridge.details(v).getContext().getExpiresAt());
                            Instant lease = Instant.now().plusSeconds(5);
                            Instant until = lease.isBefore(contextEnd) ? lease : contextEnd;
                            return tx.execute(
                                db ->
                                    db.sql(
                                            "SELECT owner_id,owner_version,lifecycle FROM"
                                                + " taska.tenants WHERE id=:t")
                                        .bind("t", tenant)
                                        .fetch()
                                        .one()
                                        .switchIfEmpty(
                                            Mono.error(
                                                new ru.taska.exception.DomainException(
                                                    ru.taska.exception.DomainStatus.NOT_FOUND,
                                                    "TENANT_NOT_FOUND")))
                                        .map(
                                            row -> {
                                              if (!Instant.now().isBefore(until))
                                                throw PlanTermsAuthority.denied();
                                              return PlanTermsOwner.newBuilder()
                                                  .setTenantId(tenant.toString())
                                                  .setOwnerId(row.get("owner_id").toString())
                                                  .setOwnerVersion(
                                                      row.get("owner_version").toString())
                                                  .setLifecycle(
                                                      Tenant.LifecycleValue.valueOf(
                                                          "LIFECYCLE_" + row.get("lifecycle")))
                                                  .setValidUntil(until.toString())
                                                  .build();
                                            }));
                          });
                }))
        .onErrorMap(
            ru.taska.exception.DomainException.class,
            mapper.GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
  }
}
