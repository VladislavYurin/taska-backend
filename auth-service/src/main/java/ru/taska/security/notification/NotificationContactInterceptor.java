package ru.taska.security.notification;

import io.grpc.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.NotificationContactServiceGrpc;
import ru.taska.security.tenant.*;

@Component
@Profile("tenant-storage")
@GlobalServerInterceptor
public class NotificationContactInterceptor implements ServerInterceptor {
  private final ServerInterceptor guarded;
  private static final String RPC =
      NotificationContactServiceGrpc.getReadMethod().getFullMethodName();

  public NotificationContactInterceptor(
      ObjectProvider<RpcContextSecurity> provider,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var security = provider.getIfAvailable();
    guarded =
        security == null
            ? null
            : new TenantServerInterceptor(
                security, Map.of(RPC, new RpcContextSecurity.Policy(false, false)), environment);
  }

  public <Q, S> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
    if (!RPC.equals(call.getMethodDescriptor().getFullMethodName()))
      return next.startCall(call, headers);
    if (guarded != null) return guarded.interceptCall(call, headers, next);
    call.close(Status.UNAVAILABLE.withDescription("Contact authority unavailable"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
