package ru.taska.security.notification;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
import ru.taska.api.b2b.v1.InvitationAccountServiceGrpc;
import ru.taska.api.b2b.v1.InvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.NotificationContactServiceGrpc;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.TenantServerInterceptor;

@Component
@Profile("tenant-storage")
@GlobalServerInterceptor
public class NotificationContactInterceptor implements ServerInterceptor {
  private final ServerInterceptor guarded;
  private static final RpcContextSecurity.Policy TENANT_READ =
      new RpcContextSecurity.Policy(true, false);
  private static final RpcContextSecurity.Policy TENANT_WRITE =
      new RpcContextSecurity.Policy(true, true);
  private static final Map<String, RpcContextSecurity.Policy> POLICIES =
      Map.of(
          NotificationContactServiceGrpc.getReadMethod().getFullMethodName(),
          new RpcContextSecurity.Policy(false, false),
          InvitationAccountServiceGrpc.getFindMethod().getFullMethodName(), TENANT_READ,
          InvitationAccountServiceGrpc.getCheckAdministrativeInviterMethod().getFullMethodName(), TENANT_READ,
          InvitationRegistrationServiceGrpc.getStageMethod().getFullMethodName(), TENANT_WRITE,
          InvitationRegistrationServiceGrpc.getRegisterMethod().getFullMethodName(), TENANT_WRITE,
          InvitationRegistrationServiceGrpc.getResolveInviteeMethod().getFullMethodName(), TENANT_READ,
          InvitationRegistrationServiceGrpc.getActivateMethod().getFullMethodName(), TENANT_WRITE);

  public NotificationContactInterceptor(
      ObjectProvider<RpcContextSecurity> provider,
      @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
    var security = provider.getIfAvailable();
    guarded =
        security == null
            ? null
            : new TenantServerInterceptor(security, POLICIES, environment);
  }

  public <Q, S> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
    String method = call.getMethodDescriptor().getFullMethodName();
    if (!POLICIES.containsKey(method))
      return next.startCall(call, headers);
    if (guarded != null) return guarded.interceptCall(call, headers, next);
    call.close(Status.UNAVAILABLE.withDescription("Contact authority unavailable"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
