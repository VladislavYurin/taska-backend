package ru.taska.security.grant;

import io.grpc.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.AdminIntegrationGrantServiceGrpc;
import ru.taska.security.tenant.*;

@Component
@GlobalServerInterceptor
final class AdminGrantInterceptor implements ServerInterceptor {
  private final ServerInterceptor guarded;

  AdminGrantInterceptor(
      ObjectProvider<RpcContextSecurity> provider,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var security = provider.getIfAvailable();
    var write = new RpcContextSecurity.Policy(false, true);
    guarded =
        security == null
            ? null
            : new TenantServerInterceptor(
                security,
                Map.of(
                    AdminIntegrationGrantServiceGrpc.getListAdminIntegrationGrantsMethod()
                            .getFullMethodName(),
                        new RpcContextSecurity.Policy(false, false),
                    AdminIntegrationGrantServiceGrpc.getCreateAdminIntegrationGrantMethod()
                            .getFullMethodName(),
                        write,
                    AdminIntegrationGrantServiceGrpc.getReplaceAdminIntegrationGrantMethod()
                            .getFullMethodName(),
                        write,
                    AdminIntegrationGrantServiceGrpc.getRevokeAdminIntegrationGrantMethod()
                            .getFullMethodName(),
                        write),
                environment);
  }

  @Override
  public <Q, R> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    if (!AdminIntegrationGrantServiceGrpc.SERVICE_NAME.equals(
        call.getMethodDescriptor().getServiceName())) return next.startCall(call, headers);
    if (guarded != null) return guarded.interceptCall(call, headers, next);
    call.close(Status.UNAVAILABLE, new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
