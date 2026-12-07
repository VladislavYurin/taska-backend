package ru.taska.security.tenant;

import java.time.Instant;
import java.util.*;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

/** Test-only mint. Production authority is installed exclusively by the transport verifier. */
public final class NotificationTestContext {
  public static VerifiedTenantContext context(
      UUID tenant, UUID user, String producer, String action, Set<String> scopes, String purpose) {
    var claims =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(
                user == null
                    ? CredentialKind.CREDENTIAL_KIND_SERVICE
                    : CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            .setIssuerService(producer)
            .setServiceIdentity(producer)
            .setServicePurpose(purpose)
            .setExpiresAt(Instant.now().plusSeconds(30).toString());
    return new VerifiedTenantContext(
        user == null ? null : user.toString(),
        tenant == null ? null : tenant.toString(),
        UUID.randomUUID().toString(),
        action,
        scopes,
        RequestContext.newBuilder().setContext(claims).build().toByteArray());
  }

  public static <T> Mono<T> as(UUID tenant, UUID user, Mono<T> work) {
    return work.contextWrite(
        context(
                tenant,
                user,
                "api-gateway",
                "notification.storage.test",
                Set.of("read", "write"),
                "USER")
            ::install);
  }

  public static <T> Mono<T> service(
      UUID tenant,
      String producer,
      String action,
      Set<String> scopes,
      String purpose,
      Mono<T> work) {
    return work.contextWrite(context(tenant, null, producer, action, scopes, purpose)::install);
  }
}
