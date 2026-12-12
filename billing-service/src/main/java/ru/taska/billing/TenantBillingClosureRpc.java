package ru.taska.billing;

import io.r2dbc.spi.ConnectionFactory;
import java.util.*;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

@GrpcService
public final class TenantBillingClosureRpc
    extends ReactorTenantBillingClosureServiceGrpc.TenantBillingClosureServiceImplBase {
  private final TenantTransactionExecutor tx;

  public TenantBillingClosureRpc(ConnectionFactory factory) {
    tx = new TenantTransactionExecutor(factory);
  }

  @Override
  public Mono<TenantBillingClosureResult> stopRenewal(Mono<TenantBillingClosureRequest> input) {
    return RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    VerifiedTenantContext.current()
                        .flatMap(
                            c -> {
                              var claim = RpcContextBridge.details(c).getContext();
                              if (!"stopTenantRenewal".equals(c.action())
                                  || !c.scopes().equals(Set.of("tenant:close"))
                                  || c.tenantId() == null
                                  || c.actorId() != null
                                  || claim.getCredentialKind()
                                      != CredentialKind.CREDENTIAL_KIND_SERVICE
                                  || !"tenant-service".equals(claim.getIssuerService())
                                  || !"tenant-service".equals(claim.getServiceIdentity())
                                  || !"TENANT_CLEANUP".equals(claim.getServicePurpose()))
                                return Mono.error(
                                    new DomainException(
                                        DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
                              UUID.fromString(q.getOperationId());
                              return stop(UUID.fromString(c.tenantId()));
                            })))
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  Mono<TenantBillingClosureResult> stop(UUID tenant) {
    return tx.execute(
        db ->
            db.sql("SELECT tenant_id FROM taska.subscriptions WHERE tenant_id=:t FOR UPDATE")
                .bind("t", tenant)
                .fetch()
                .one()
                .switchIfEmpty(
                    Mono.error(
                        new DomainException(DomainStatus.UNAVAILABLE, "SUBSCRIPTION_MISSING")))
                .flatMap(
                    row ->
                        db.sql(
                                """
                                UPDATE taska.subscriptions SET renewal_enabled=false,renewal_cancelled=true,autopay_state='DISABLED',
                                  next_plan_version_id=NULL,next_effective_at=NULL,version=version+1,updated_at=clock_timestamp()
                                WHERE tenant_id=:t AND (renewal_enabled OR NOT renewal_cancelled OR autopay_state<>'DISABLED'
                                  OR next_plan_version_id IS NOT NULL OR next_effective_at IS NOT NULL)
                                """)
                            .bind("t", tenant)
                            .fetch()
                            .rowsUpdated())
                .then(
                    db.sql(
                            """
                            SELECT EXISTS(SELECT 1 FROM taska.payment_attempts WHERE tenant_id=:t AND state IN ('ACCEPTED','SUBMITTED','UNKNOWN','PENDING'))
                               OR EXISTS(SELECT 1 FROM taska.invoice_refund_requests WHERE tenant_id=:t AND state IN ('REQUESTED','APPROVED','SUBMITTING','UNKNOWN'))
                               AS pending
                            """)
                        .bind("t", tenant)
                        .map(
                            (r, m) ->
                                TenantBillingClosureResult.newBuilder()
                                    .setRenewalStopped(true)
                                    .setPendingFinance(Boolean.TRUE.equals(r.get("pending")))
                                    .build())
                        .one()));
  }
}
