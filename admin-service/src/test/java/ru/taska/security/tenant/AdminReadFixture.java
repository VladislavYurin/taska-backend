package ru.taska.security.tenant;

import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

public final class AdminReadFixture {
    private AdminReadFixture() {}

    public static <T> Mono<T> query(UUID tenant, String action, Mono<T> read) {
        return call(tenant, action, false, UUID.randomUUID(), UUID.randomUUID().toString(), read);
    }

    public static <T> Mono<T> call(UUID tenant, String action, boolean modify, UUID actorId,
                                  String requestId, Mono<T> read) {
        String actor = actorId.toString();
        String session = UUID.randomUUID().toString();
        var c = TrustedTenantContext.newBuilder().setActorUserId(actor).setSessionId(session)
                .setIssuerService("api-gateway").setAudienceService("admin-service").setActorGeneration("2")
                .setCredentialId(session).setAction(action).addScopes(modify ? "write" : "read")
                .setAdministrativeLevel(modify ? AdminGrant.LevelValue.LEVEL_MODIFY : AdminGrant.LevelValue.LEVEL_READ);
        if (tenant == null) {
            c.setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                    .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_PLATFORM));
        } else {
            c.setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT).setTenantId(tenant.toString())
                    .setAdministrativeScope(AdminScope.newBuilder().setKind(AdminScope.KindValue.KIND_TENANT_SET)
                            .addTenantIds(tenant.toString()));
        }
        byte[] wire = RequestContext.newBuilder().setContext(c).build().toByteArray();
        return RpcContextBridge.install(read, new VerifiedTenantContext(actor, c.getTenantId(),
                requestId, action, Set.of(modify ? "write" : "read"), wire));
    }
}
