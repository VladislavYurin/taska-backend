package ru.taska.security.tenant;
import java.util.Set;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
public final class DirectoryContextFixture {
  public static <T> Mono<T> withClaims(TrustedTenantContext claims, Mono<T> work) {
    var verified = new VerifiedTenantContext(claims.getActorUserId(),claims.getTenantId(),
        java.util.UUID.randomUUID().toString(),claims.getAction(),Set.copyOf(claims.getScopesList()),
        RequestContext.newBuilder().setContext(claims).build().toByteArray());
    return work.contextWrite(verified::install);
  }
}
