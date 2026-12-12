package ru.taska.transport.grpc;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.Context;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.v1.ValidateAccessTokenRequest;
import ru.taska.api.auth.v1.ValidateAccessTokenRequestBody;
import ru.taska.api.common.v1.Header;
import ru.taska.api.common.v1.UserContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.gateway.GatewayCredentialResolver;
import ru.taska.security.oauth.AdminGrantAuthority;
import ru.taska.security.tenant.ManagedRpcPeerInterceptor;
import ru.taska.service.AuthService;

class McpPatBoundaryTest {
  private final AuthService legacy = mock(AuthService.class);
  private final AdminGrantAuthority admins = mock(AdminGrantAuthority.class);
  private final GatewayCredentialResolver tenants = mock(GatewayCredentialResolver.class);
  private final AuthGrpcService rpc = new AuthGrpcService(legacy, null);
  private final String secret = "tsk_pat_fixture";

  McpPatBoundaryTest() {
    ReflectionTestUtils.setField(rpc, "adminGrants", admins);
    ReflectionTestUtils.setField(rpc, "gatewayCredentials", tenants);
  }

  private Mono<UserContext> call(String peer, String node, boolean mcp, boolean allow) throws Exception {
    var request = ValidateAccessTokenRequest.newBuilder()
        .setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()).setNodeId(node))
        .setBody(ValidateAccessTokenRequestBody.newBuilder().setAccessToken(secret)
            .setAllowPersonalToken(allow).setMcpAdminPat(mcp)).build();
    var transport = peer == null ? Context.ROOT : Context.ROOT.withValue(ManagedRpcPeerInterceptor.PEER, peer);
    // Subscribe outside the transport context to ensure caller identity was captured at entry.
    return transport.call(() -> rpc.validateAccessToken(Mono.just(request))).map(r -> r.getUserContext());
  }

  @Test
  void onlyAuthenticatedMcpCanRequestTheBoundPatProjection() {
    for (String peer : new String[] {null, "api-gateway", "tenant-service"})
      assertThrows(DomainException.class, () -> call(peer, "mcp-server", true, true).block());
    assertThrows(DomainException.class, () -> call("mcp-server", "api-gateway", true, true).block());
    assertThrows(DomainException.class, () -> call("mcp-server", "mcp-server", true, false).block());
    verifyNoInteractions(admins, tenants, legacy);
  }

  @Test
  void ordinaryValidationCannotOptIntoScopedCredentialsByNodeName() {
    when(legacy.validateAccessToken(secret)).thenReturn(Mono.error(
        new DomainException(DomainStatus.UNAUTHENTICATED, "invalid")));
    assertThrows(DomainException.class, () -> call("mcp-server", "mcp-server", false, true).block());
    verify(legacy).validateAccessToken(secret);
    verifyNoInteractions(admins, tenants);
  }

  @Test
  void adminAuthorityHasPriorityAndAnOutageCannotFallThrough() throws Exception {
    var admin = UserContext.newBuilder().addScopes("accounts:manage").build();
    when(admins.mcpPat(secret)).thenReturn(Mono.just(admin), Mono.error(
        new DomainException(DomainStatus.UNAVAILABLE, "offline")));
    assertEquals(admin, call("mcp-server", "mcp-server", true, true).block());
    assertEquals(DomainStatus.UNAVAILABLE, assertThrows(DomainException.class,
        () -> call("mcp-server", "mcp-server", true, true).block()).getStatus());
    verifyNoInteractions(tenants, legacy);
  }

  @Test
  void onlyAnEmptyAdminLookupTriesTheScopedPatAndNeverLegacy() throws Exception {
    var user = UserContext.newBuilder().addScopes("read").build();
    when(admins.mcpPat(secret)).thenReturn(Mono.empty());
    when(tenants.mcpTenantPat(secret)).thenReturn(Mono.just(user), Mono.error(
        new DomainException(DomainStatus.UNAUTHENTICATED, "revoked")));
    assertEquals(user, call("mcp-server", "mcp-server", true, true).block());
    assertThrows(DomainException.class, () -> call("mcp-server", "mcp-server", true, true).block());
    verifyNoInteractions(legacy);
  }
}
