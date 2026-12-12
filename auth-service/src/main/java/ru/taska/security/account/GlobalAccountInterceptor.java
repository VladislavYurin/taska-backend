package ru.taska.security.account;

import io.grpc.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@Component
@GlobalServerInterceptor
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class GlobalAccountInterceptor implements ServerInterceptor {
  private static final Map<String, RpcContextSecurity.Policy> POLICIES =
      Map.of(
          AdminUserManagementServiceGrpc.getAdminDeleteAccountMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, true),
          AdminUserManagementServiceGrpc.getGetGlobalAccountMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AdminUserManagementServiceGrpc.getChangeGlobalAccountMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, true));
  private final ServerInterceptor guarded;

  public GlobalAccountInterceptor(
      ObjectProvider<RpcContextSecurity> security,
      @Value("${DEPLOY_ENVIRONMENT:local}") String env) {
    var s = security.getIfAvailable();
    guarded = s == null ? null : new TenantServerInterceptor(s, POLICIES, env);
  }

  public <Q, S> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
    if (!POLICIES.containsKey(call.getMethodDescriptor().getFullMethodName()))
      return next.startCall(call, headers);
    if (guarded != null) return guarded.interceptCall(call, headers, next);
    call.close(
        Status.UNAVAILABLE.withDescription("Global account authority unavailable"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
