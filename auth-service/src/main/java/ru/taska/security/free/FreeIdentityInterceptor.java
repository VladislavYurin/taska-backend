package ru.taska.security.free;

import io.grpc.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.FreeIdentityServiceGrpc;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.TenantServerInterceptor;

@Component
@Profile("tenant-storage")
@GlobalServerInterceptor
public class FreeIdentityInterceptor implements ServerInterceptor {
  private static final String RPC =
      FreeIdentityServiceGrpc.getReadFreeIdentityMethod().getFullMethodName();
  private final ServerInterceptor delegate;

  public FreeIdentityInterceptor(
      ObjectProvider<RpcContextSecurity> security,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var trust = security.getIfAvailable();
    delegate =
        trust == null
            ? null
            : new TenantServerInterceptor(
                trust, Map.of(RPC, new RpcContextSecurity.Policy(false, false)), environment);
  }

  public <Q, S> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
    if (!RPC.equals(call.getMethodDescriptor().getFullMethodName()))
      return next.startCall(call, headers);
    if (delegate != null) return delegate.interceptCall(call, headers, next);
    call.close(
        Status.UNAVAILABLE.withDescription("Free identity authority unavailable"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
