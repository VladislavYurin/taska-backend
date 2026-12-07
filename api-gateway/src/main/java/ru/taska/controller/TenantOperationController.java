package ru.taska.controller;

import io.grpc.Status;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.Operation;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.filter.GatewayContextFactory;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.service.ProjectDeletionClient;
import ru.taska.service.TenantManagementClient;
import ru.taska.service.TenantRestViews;

/** A shared URL delegates only an absent operation to the second data owner. */
@RestController
public class TenantOperationController {
  private final GatewayRequestExecutor executor;
  private final GatewayContextFactory contexts;
  private final TenantManagementClient tenants;
  private final ProjectDeletionClient projects;

  public TenantOperationController(
      GatewayRequestExecutor executor,
      GatewayContextFactory contexts,
      TenantManagementClient tenants,
      ProjectDeletionClient projects) {
    this.executor = executor;
    this.contexts = contexts;
    this.tenants = tenants;
    this.projects = projects;
  }

  @GetMapping("/api/v1/tenants/{tenantId}/operations/{operationId}")
  public Mono<ResponseEntity<Object>> get(
      @PathVariable UUID tenantId, @PathVariable UUID operationId, ServerWebExchange e) {
    e.getResponse().getHeaders().setCacheControl("private, no-store");
    return executor
        .execute(
            e,
            EndpointSecurity.PROTECTED,
            c -> {
              // Tenant provisioning is web-session only. Preserve project-operation reads for
              // tenant integrations without forwarding them to an incompatible tenant RPC.
              if (c.verified() != null) {
                var kind = RpcContextBridge.details(c.verified()).getContext().getCredentialKind();
                if (kind == ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_USER_PAT
                    || kind == ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_USER_OAUTH)
                  return projects.get(tenantId, operationId, c);
              }
              return tenants
                  .operation(tenantId, operationId, c)
                  .onErrorResume(
                      error -> Status.fromThrowable(error).getCode() == Status.Code.NOT_FOUND,
                      error -> project(tenantId, operationId, e, c, error));
            })
        .map(TenantRestViews::rest)
        .map(ResponseEntity::ok);
  }

  private Mono<Operation> project(
      UUID tenant, UUID operation, ServerWebExchange e, GatewayContext current, Throwable absent) {
    if (current.verified() != null && current.verified().tenantId() != null)
      return projects.get(tenant, operation, current);
    // Global account scope cannot become tenant scope. Auth re-checks current admin role and MFA.
    return contexts
        .projectOperationContext(e, tenant, current.requestId())
        .onErrorResume(
            error -> Status.fromThrowable(error).getCode() == Status.Code.PERMISSION_DENIED,
            error -> Mono.error(absent))
        .flatMap(
            admin ->
                RpcContextBridge.install(projects.get(tenant, operation, admin), admin.verified()));
  }
}
