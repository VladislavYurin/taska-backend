package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static ru.taska.api.b2b.v1.CredentialKind.*;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcErrorDetails;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.MutationOptions;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.ActionChannel;
import ru.taska.domain.GatewayContext;
import ru.taska.service.TenantManagementClient;

class RevokeWebSessionAuthorityTest {
  @Test
  void revokeRejectsTenantCredentialsAndMissingGlobalSessionBeforeOpeningAnyRpc() {
    var providers = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    var security = mock(RpcContextSecurity.class);
    var channels = mock(TrustedRpcChannels.class);
    providers.registerSingleton("security", security);
    providers.registerSingleton("channels", channels);
    var client = new TenantManagementClient(
        providers.getBeanProvider(RpcContextSecurity.class), providers.getBeanProvider(ManagedRpcTrust.class),
        providers.getBeanProvider(TrustedRpcChannels.class), mock(GrpcClientProperties.class),
        "tenant-service", 9099, "billing-service", 9100);
    var tenant = UUID.randomUUID().toString();
    var key = MutationOptions.newBuilder().setIdempotencyKey(UUID.randomUUID().toString()).build();
    for (var context : java.util.List.of(
        context(CREDENTIAL_KIND_WEB_TENANT, tenant, true),
        context(CREDENTIAL_KIND_WEB_TENANT, null, true),
        context(CREDENTIAL_KIND_WEB_GLOBAL, tenant, true),
        context(CREDENTIAL_KIND_WEB_GLOBAL, null, false))) {
      StepVerifier.create(client.revokeWebSession(key, context))
          .expectErrorSatisfies(error -> {
            var failure = assertInstanceOf(StatusRuntimeException.class, error);
            assertEquals(Status.Code.PERMISSION_DENIED, failure.getStatus().getCode());
            assertEquals("SESSION_REQUIRED", GrpcErrorDetails.decode(failure.getTrailers()).get("code"));
          }).verify();
    }
    verifyNoInteractions(security, channels);
  }

  private static GatewayContext context(CredentialKind kind, String tenant, boolean session) {
    var actor = UUID.randomUUID().toString();
    var request = UUID.randomUUID().toString();
    // Even the requested scope cannot substitute for a global web session.
    var claims = TrustedTenantContext.newBuilder().setActorUserId(actor)
        .setCredentialKind(kind).addScopes("tenants:select");
    if (tenant != null) claims.setTenantId(tenant);
    if (session) claims.setSessionId(UUID.randomUUID().toString());
    var verified = new VerifiedTenantContext(actor, tenant, request, "gatewayRequest",
        Set.of("tenants:select"), RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return new GatewayContext(request, "api-gateway", null, ActionChannel.UI, verified);
  }
}
