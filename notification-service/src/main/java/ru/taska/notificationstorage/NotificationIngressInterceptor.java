package ru.taska.notificationstorage;

import io.grpc.*;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.NotificationDeliveryServiceGrpc;
import ru.taska.api.b2b.v1.NotificationIngressServiceGrpc;
import ru.taska.security.tenant.*;

@Component
@Profile("tenant-storage")
@GlobalServerInterceptor
public class NotificationIngressInterceptor implements ServerInterceptor {
  private final ServerInterceptor guarded;
  private final Map<String, RpcContextSecurity.Policy> policies =
      Map.of(
          ru.taska.api.b2b.v1.TenantCleanupGrpc.getCleanMethod().getFullMethodName(), new RpcContextSecurity.Policy(true,true),
          NotificationIngressServiceGrpc.getPublishTenantEventMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(true, false),
          NotificationIngressServiceGrpc.getPublishAccountEventMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          NotificationIngressServiceGrpc.getCreateOwnerNoticeMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(true, false),
          NotificationDeliveryServiceGrpc.getEnqueueTenantPrivateMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(true, false),
          NotificationDeliveryServiceGrpc.getEnqueueAccountPrivateMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          NotificationDeliveryServiceGrpc.getReadTenantInvitationDeliveryMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(true, false),
          NotificationDeliveryServiceGrpc.getRunTenantMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(true, false),
          ru.taska.api.b2b.v1.AccountDeletionChannelsServiceGrpc.getReadMethod()
                  .getFullMethodName(),
              new RpcContextSecurity.Policy(false, false),
          NotificationDeliveryServiceGrpc.getRunAccountMethod().getFullMethodName(),
              new RpcContextSecurity.Policy(false, false));

  public NotificationIngressInterceptor(
      ObjectProvider<RpcContextSecurity> provider,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var security = provider.getIfAvailable();
    guarded =
        security == null ? null : new TenantServerInterceptor(security, policies, environment);
  }

  @Override
  public <Q, S> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
    if (!policies.containsKey(call.getMethodDescriptor().getFullMethodName()))
      return next.startCall(call, headers);
    if (guarded != null) return guarded.interceptCall(call, headers, next);
    call.close(
        Status.UNAVAILABLE.withDescription("Notification ingress authority unavailable"),
        new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
