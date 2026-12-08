package ru.taska.security.recovery;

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
public class RecoveryInterceptor implements ServerInterceptor {
  private static final Map<String, RpcContextSecurity.Policy> POLICIES =
      Map.of(
          PasswordRecoveryServiceGrpc.getRequestPasswordRecoveryMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, true),
          PasswordRecoveryServiceGrpc.getCompletePasswordRecoveryMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, true),
          PasswordRecoveryServiceGrpc.getRunOutboxMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AccountEmailChangeServiceGrpc.getRunOutboxMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AccountDeletionServiceGrpc.getPrerequisitesMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AccountDeletionServiceGrpc.getStartMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AccountDeletionServiceGrpc.getConfirmMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          AccountDeletionServiceGrpc.getRunOutboxMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          PrivateDeliverySourceServiceGrpc.getPrepareMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false));
  private final ServerInterceptor guarded;

  public RecoveryInterceptor(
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
        Status.UNAVAILABLE.withDescription("Recovery authority unavailable"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
