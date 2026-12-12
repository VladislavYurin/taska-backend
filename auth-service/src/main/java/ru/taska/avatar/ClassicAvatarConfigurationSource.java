package ru.taska.avatar;

import jakarta.annotation.PreDestroy;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.PlatformConfigurationSnapshot;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.security.tenant.FileMtlsRpcChannels;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.ManagedServiceContexts;
import ru.taska.security.tenant.RpcControlClient;
import ru.taska.security.tenant.RpcContextSecurity;

/** Исходящий маршрут чтения Root для classic со своей служебной идентичностью. */
@Component
@ConditionalOnExpression("${taska.avatar.classic-root.enabled:false} && !${taska.rpc.context.enabled:false}")
final class ClassicAvatarConfigurationSource implements PlatformConfigurationSnapshotCache.Source {
    private static final String IDENTITY = "classic-avatar-reader";
    private static final String ROOT = "tenant-service";

    private final RpcControlClient control;
    private final ManagedDomainReads reads;

    ClassicAvatarConfigurationSource(
            @Value("${taska.avatar.classic-root.host:tenant-service}") String host,
            @Value("${taska.avatar.classic-root.port:9099}") int port,
            @Value("${taska.avatar.classic-root.authority-host}") String authorityHost,
            @Value("${taska.avatar.classic-root.authority-port:9091}") int authorityPort,
            @Value("${taska.avatar.classic-root.trust-snapshot}") Path snapshot,
            @Value("${taska.avatar.classic-root.signing-key}") Path signingKey,
            @Value("${taska.avatar.classic-root.ca-certificate}") Path ca,
            @Value("${taska.avatar.classic-root.certificate}") Path certificate,
            @Value("${taska.avatar.classic-root.private-key}") Path privateKey,
            @Value("${DEPLOY_ENVIRONMENT:local}") String environment) {
        var clock = Clock.systemUTC();
        var trust = new ManagedRpcTrust(snapshot, signingKey, IDENTITY, environment, clock);
        var tls = new FileMtlsRpcChannels(ca, certificate, privateKey, environment);
        control = new RpcControlClient(tls.create(authorityHost, authorityPort, "auth-service"));
        try {
            var security = new RpcContextSecurity(IDENTITY, clock, trust,
                    (issuer, assertionId, retainUntil) -> Mono.just(false),
                    (request, rpc, policy) -> Mono.fromCallable(() -> trust.allowed(request, rpc, policy)),
                    (issuer, kid, fingerprint) -> control.currentKey(IDENTITY, issuer, kid, fingerprint));
            var channel = tls.create(host, port, ROOT);
            reads = new ManagedDomainReads(new ManagedServiceContexts(IDENTITY, trust, security), security,
                    Map.of(ROOT, channel));
        } catch (RuntimeException error) {
            control.close();
            throw error;
        }
    }

    @Override
    public Mono<PlatformConfigurationSnapshot> current() {
        return reads.configuration();
    }

    @PreDestroy
    void close() {
        reads.close();
        control.close();
    }
}
