package ru.taska.avatar;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Решение для аватара не зависит от компании, её тарифа или квоты. */
@Component
public final class AvatarUploadPolicy {
    public record Availability(boolean allowed, List<String> disabledFlags, boolean unavailable) {}

    private static final String FLAG = "AVATAR_UPLOAD";
    private final PlatformConfigurationSnapshotCache cache;

    public AvatarUploadPolicy(ObjectProvider<ManagedDomainReads> reads,
                              ObjectProvider<ClassicAvatarConfigurationSource> classicReads) {
        this.cache = new PlatformConfigurationSnapshotCache(
                () -> Mono.defer(() -> {
                    var classic = classicReads.getIfAvailable();
                    if (classic != null) {
                        return classic.current();
                    }
                    var source = reads.getIfAvailable();
                    return source == null ? Mono.error(unavailable()) : source.configuration();
                }), (context, change) -> Mono.just(false), Clock.systemUTC(), Duration.ofSeconds(30));
    }

    public Mono<Void> requireEnabled() {
        return current().flatMap(enabled -> enabled ? Mono.empty() : Mono.error(
                new DomainException(DomainStatus.PERMISSION_DENIED, "Загрузка аватара выключена",
                        Map.of("code", "CAPABILITY_DISABLED", "reason", "CAPABILITY_DISABLED",
                                "disabledFlags", FLAG))));
    }

    public Mono<Availability> availability() {
        return current()
                .map(enabled -> new Availability(enabled, enabled ? List.of() : List.of(FLAG), false))
                .onErrorReturn(new Availability(false, List.of(), true));
    }

    Mono<Void> requireSource() {
        return current().then();
    }

    private Mono<Boolean> current() {
        return cache.resolve(PlatformConfigurationSnapshotCache.Use.ADMISSION)
                .timeout(Duration.ofMillis(1200))
                .flatMap(lease -> Mono.justOrEmpty(lease.flags().get(Flag.AVATAR_UPLOAD)))
                .switchIfEmpty(Mono.error(unavailable()))
                .onErrorMap(error -> unavailable());
    }

    private static DomainException unavailable() {
        return new DomainException(DomainStatus.UNAVAILABLE, "Недоступен флаг загрузки аватара",
                Map.of("code", "DEPENDENCY_UNAVAILABLE", "reason", "DEPENDENCY_UNAVAILABLE"));
    }
}
