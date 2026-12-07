package ru.taska.tenant;

import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.entitlement.TenantTaskQuotaSource;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.*;

/**
 * Aggregate lifetime quota comes from the issue data owner, with no project identifiers in REST.
 */
final class ManagedTaskQuotaSource implements TenantTaskQuotaSource {
  private final ManagedDomainReads reads;
  private final ManagedServiceContexts contexts;
  private final RpcContextSecurity security;

  ManagedTaskQuotaSource(
      ManagedDomainReads reads, ManagedServiceContexts contexts, RpcContextSecurity security) {
    this.reads = reads;
    this.contexts = contexts;
    this.security = security;
  }

  public Mono<TenantTaskQuotaSummary> current(UUID tenant) {
    return VerifiedTenantContext.current()
        .flatMap(
            parent -> {
              if (!tenant.toString().equals(parent.tenantId()))
                return Mono.error(
                    TenantRegistryService.fail(DomainStatus.PERMISSION_DENIED, "TENANT_MISMATCH"));
              String rpc =
                  ProjectQuotaReadServiceGrpc.getGetTenantTaskQuotaSummaryMethod()
                      .getFullMethodName();
              var policy = new RpcContextSecurity.Policy(true, false);
              return contexts
                  .authorize(
                      "billing",
                      "issue-service",
                      rpc,
                      "getTenantTaskQuotaSummary",
                      tenant,
                      Set.of("read"),
                      policy)
                  .flatMap(
                      v -> {
                        var request =
                            GetTenantTaskQuotaSummaryRequest.newBuilder()
                                .setContext(RpcContextBridge.details(v))
                                .setTenantId(tenant.toString())
                                .build();
                        return security
                            .sign(v, request, rpc, policy)
                            .flatMap(
                                assertion -> {
                                  var headers = new Metadata();
                                  headers.put(
                                      Metadata.Key.of(
                                          "x-taska-context", Metadata.ASCII_STRING_MARSHALLER),
                                      assertion);
                                  return ReactorProjectQuotaReadServiceGrpc.newReactorStub(
                                          reads.channel("issue-service"))
                                      .withDeadlineAfter(5, TimeUnit.SECONDS)
                                      .withInterceptors(
                                          MetadataUtils.newAttachHeadersInterceptor(headers))
                                      .getTenantTaskQuotaSummary(request);
                                });
                      });
            });
  }
}
