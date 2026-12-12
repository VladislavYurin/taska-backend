package ru.taska.config;

import io.grpc.ServerInterceptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.grpc.server.GlobalServerInterceptor;
import ru.taska.security.tenant.*;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
public class TrustedRpcConfiguration {
  @Bean
  @GlobalServerInterceptor
  ServerInterceptor retentionAuditSecurity(
      ObjectProvider<RpcContextSecurity> security,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var rpc = ru.taska.api.b2b.v1.RetentionAuditServiceGrpc.getAppendMethod().getFullMethodName();
    var trust = security.getIfAvailable();
    var interceptor = trust == null ? null : new TenantServerInterceptor(
        trust, java.util.Map.of(rpc, new RpcContextSecurity.Policy(false, true)), environment);
    return new ServerInterceptor() {
      @Override public <Q, R> io.grpc.ServerCall.Listener<Q> interceptCall(
          io.grpc.ServerCall<Q, R> call, io.grpc.Metadata headers,
          io.grpc.ServerCallHandler<Q, R> next) {
        if (!rpc.equals(call.getMethodDescriptor().getFullMethodName())) return next.startCall(call, headers);
        if (interceptor != null) return interceptor.interceptCall(call, headers, next);
        call.close(io.grpc.Status.UNAVAILABLE, new io.grpc.Metadata());
        return new io.grpc.ServerCall.Listener<>() {};
      }
    };
  }

  @Bean
  @GlobalServerInterceptor
  ServerInterceptor legacyTrustedRpc(
      ObjectProvider<RpcContextSecurity> security,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    return new LegacyRpcServerInterceptor("admin-service", security.getIfAvailable(), environment);
  }
}
