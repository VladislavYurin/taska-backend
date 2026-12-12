package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.RpcActorFacts;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.registry.v1.IssueTypeWorkflowReservationGrpc;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

class TenantDecisionFactsRpcBindingTest {
  private final AtomicReference<String> observedRpc = new AtomicReference<>();
  private final AtomicReference<Mono<RpcActorFacts>> response = new AtomicReference<>();
  private final RpcTrustBackend identity =
      new RpcTrustBackend() {
        public Mono<Boolean> allowed(
            RequestContext c, String rpc, RpcContextSecurity.Policy policy) {
          return unexpected();
        }

        public Mono<Boolean> consume(String recipient, String issuer, String jti, Instant until) {
          return unexpected();
        }

        public Mono<Boolean> currentKey(
            String recipient, String issuer, String kid, String fingerprint) {
          return unexpected();
        }

        public Mono<RpcActorFacts> actorFacts(
            RequestContext c, String rpc, RpcContextSecurity.Policy policy) {
          observedRpc.set(rpc);
          if (response.get() != null) return response.get();
          return Mono.error(new DomainException(DomainStatus.UNAVAILABLE, "PRIMARY_PROBE"));
        }
      };

  private static <T> Mono<T> unexpected() {
    return Mono.error(new AssertionError("Unexpected test I/O"));
  }

  private final ConnectionFactory database =
      new ConnectionFactory() {
        public Mono<Connection> create() {
          return unexpected();
        }

        public ConnectionFactoryMetadata getMetadata() {
          return () -> "PostgreSQL";
        }
      };
  private final TenantDecisionFacts facts =
      new TenantDecisionFacts(
          new TenantTransactionExecutor(database),
          new ManagedDomainReads(null, null, Map.of()),
          identity,
          Map.of(),
          Clock.systemUTC());

  private VerifiedTenantContext context(String audience, String action) {
    return new VerifiedTenantContext(
        UUID.randomUUID().toString(),
        UUID.randomUUID().toString(),
        "request",
        action,
        Set.of("write", "read"),
        RequestContext.newBuilder()
            .setContext(
                TrustedTenantContext.newBuilder().setAudienceService(audience).setAction(action))
            .build()
            .toByteArray());
  }

  @Test
  void quotaOwnerRequiresMatchingGrantFromTheBoundPrimaryBeforeReadingTenantData() {
    String action = "projectQuotaInventory";
    String rpc = "ru.taska.b2b.v1.ProjectQuotaOwnerService/Inventory";
    String tenant = UUID.randomUUID().toString(), actor = UUID.randomUUID().toString();
    var claims = TrustedTenantContext.newBuilder().setTenantId(tenant).setActorUserId(actor)
        .setActorGeneration("2").setCredentialId(UUID.randomUUID().toString())
        .setCredentialKind(CredentialKind.CREDENTIAL_KIND_ADMIN_PAT)
        .setGrantId(UUID.randomUUID().toString()).setGrantGeneration("3")
        .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
            .addTenantIds(tenant))
        .setAdministrativeLevel(AdminGrant.LevelValue.LEVEL_READ)
        .setIssuerService("tenant-service").setAudienceService("project-service")
        .setAction(action).addScopes("read").build();
    var verified = new VerifiedTenantContext(actor, tenant, "request", action, Set.of("read"),
        RequestContext.newBuilder().setContext(claims).build().toByteArray());
    var primary = new TenantDecisionFacts(new TenantTransactionExecutor(database),
        new ManagedDomainReads(null, null, Map.of()), identity,
        Map.of(action, new TenantDecisionFacts.Binding(rpc, new RpcContextSecurity.Policy(true, false))),
        Clock.systemUTC());
    var stale = RpcActorFacts.newBuilder().setActorUserId(actor).setActorGeneration("2")
        .setCredentialId(claims.getCredentialId()).setGlobalAdmin(true).addScopes("read")
        .setExpiresAt(Instant.now().plusSeconds(30).toString())
        .setAdministrativeGrant(AdminGrant.newBuilder().setId(claims.getGrantId()).setVersion("1")
            .setActorUserId(actor).setLevel(claims.getAdministrativeLevel())
            .setScope(claims.getAdministrativeScope())).build();
    for (var answer : java.util.List.of(Mono.<RpcActorFacts>empty(), Mono.just(stale),
        Mono.just(stale.toBuilder().clearAdministrativeGrant().build()))) {
      response.set(answer);
      assertEquals(DomainStatus.PERMISSION_DENIED,
          assertThrows(DomainException.class, () -> primary.quotaGrant(verified).block()).getStatus());
      assertEquals(rpc, observedRpc.getAndSet(null));
    }
  }

  @Test
  void explicitHandlerRpcIsPassedToPrimaryInsteadOfAmbiguousShortAction() {
    String rpc = IssueTypeWorkflowReservationGrpc.getGetMethod().getFullMethodName();
    var error =
        assertThrows(
            DomainException.class,
            () ->
                RpcContextBridge.install(
                        facts.currentForRpc("write", rpc), context("workflow-service", "get"))
                    .block());
    assertEquals("PRIMARY_PROBE", error.getMessage());
    assertEquals(rpc, observedRpc.get());
  }

  @Test
  void wrongAudienceOrActionIsRejectedBeforePrimary() {
    String rpc = IssueTypeWorkflowReservationGrpc.getGetMethod().getFullMethodName();
    for (var c :
        java.util.List.of(
            context("project-service", "get"), context("workflow-service", "apply"))) {
      assertEquals(
          DomainStatus.PERMISSION_DENIED,
          assertThrows(
                  DomainException.class,
                  () -> RpcContextBridge.install(facts.currentForRpc("write", rpc), c).block())
              .getStatus());
    }
    assertNull(observedRpc.get());
  }
}
