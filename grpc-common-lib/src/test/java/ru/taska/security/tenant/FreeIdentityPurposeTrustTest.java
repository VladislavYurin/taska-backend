package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.FreeIdentityServiceGrpc;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;

class FreeIdentityPurposeTrustTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"FREE_ELIGIBILITY,free:identity", "FREE_MINIMIZATION,free:minimize"})
  void onlyConfiguredServicePurposeAndScopeAreAccepted(String purpose, String scope)
      throws Exception {
    var rpc = FreeIdentityServiceGrpc.getReadFreeIdentityMethod().getFullMethodName();
    var fixture = new ManagedTrustFixture(directory, List.of("tenant-service", "auth-service"));
    fixture.edges.add(
        new ManagedRpcTrust.Edge(
            "tenant-service",
            "auth-service",
            rpc,
            "readFreeIdentity",
            Set.of("SERVICE"),
            Set.of(scope),
            purpose,
            Set.of("tenant-service"),
            "NONE",
            Set.of()));
    fixture.write();
    var trust = fixture.trust("tenant-service");
    var claim =
        TrustedTenantContext.newBuilder()
            .setContextVersion(1)
            .setIssuerService("tenant-service")
            .setAudienceService("auth-service")
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setActorGeneration("1")
            .setServiceIdentity("tenant-service")
            .setServicePurpose(purpose)
            .setAction("readFreeIdentity")
            .addScopes(scope)
            .setIssuedAt(Instant.now().toString())
            .setExpiresAt(Instant.now().plusSeconds(30).toString());
    var policy = new RpcContextSecurity.Policy(false, false);
    assertTrue(trust.allowed(RequestContext.newBuilder().setContext(claim).build(), rpc, policy));
    for (var invalid :
        List.of(
            claim
                .clone()
                .setServicePurpose(
                    "FREE_ELIGIBILITY".equals(purpose) ? "FREE_MINIMIZATION" : "FREE_ELIGIBILITY"),
            claim.clone().setServiceIdentity("auth-service"),
            claim.clone().setTenantId(UUID.randomUUID().toString()),
            claim.clone().addScopes("write")))
      assertFalse(
          trust.allowed(RequestContext.newBuilder().setContext(invalid).build(), rpc, policy));
    assertFalse(
        trust.allowed(
            RequestContext.newBuilder().setContext(claim).build(), rpc + "Other", policy));
  }
}
