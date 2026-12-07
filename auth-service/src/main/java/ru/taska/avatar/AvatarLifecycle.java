package ru.taska.avatar;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.avatar.AvatarAdminAccess.Operator;
import ru.taska.dto.AvatarDto;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.ProfileMapper;
import ru.taska.repository.UserAvatarRepository;
import ru.taska.storage.dto.PresignedUploadResult;

@Slf4j
@Service
public final class AvatarLifecycle {
    private static final Duration PUT_WINDOW = Duration.ofMinutes(5);
    private static final Duration INTENT_TTL = Duration.ofMinutes(15);
    private final AvatarManifestStore store;
    private final AvatarObjects objects;
    private final AvatarUploadPolicy policy;
    private final AvatarLimits limits;
    private final ProfileMapper mapper;
    private final UserAvatarRepository avatars;
    private final AvatarAdminAccess adminAccess;
    private final Clock clock = Clock.systemUTC();
    private final AtomicBoolean cleaning = new AtomicBoolean();

    public AvatarLifecycle(AvatarManifestStore store, AvatarObjects objects, AvatarUploadPolicy policy,
                           AvatarLimits limits, ProfileMapper mapper, UserAvatarRepository avatars,
                           AvatarAdminAccess adminAccess) {
        this.store = store;
        this.objects = objects;
        this.policy = policy;
        this.limits = limits;
        this.mapper = mapper;
        this.avatars = avatars;
        this.adminAccess = adminAccess;
    }

    public Mono<PresignedUploadResult> initiate(UUID user, String mime, long bytes) {
        return initiate(user, mime, bytes, null);
    }

    public Mono<PresignedUploadResult> initiateAsAdmin(UUID target, String mime, long bytes) {
        return adminAccess.current("createAdminAvatarUploadUrl")
                .flatMap(operator -> initiate(target, mime, bytes, operator));
    }

    private Mono<PresignedUploadResult> initiate(UUID user, String mime, long bytes, Operator operator) {
        return Mono.defer(() -> {
            limits.validate(mime, bytes);
            return checkUploadPolicy(operator).then(Mono.defer(() -> {
                var now = clock.instant();
                return store.reserve(user, mime, bytes, now.plus(PUT_WINDOW), now.plus(INTENT_TTL), operator);
            })).flatMap(objects::presign);
        });
    }

    public Mono<AvatarDto> confirm(UUID user, String key, String filename, String mime) {
        return confirm(user, key, filename, mime, null);
    }

    public Mono<AvatarDto> confirmAsAdmin(UUID target, String key, String filename, String mime) {
        return adminAccess.current("confirmAdminAvatarUpload")
                .flatMap(operator -> confirm(target, key, filename, mime, operator));
    }

    private Mono<AvatarDto> confirm(UUID user, String key, String filename, String mime, Operator operator) {
        return checkUploadPolicy(operator).then(Mono.defer(() -> {
            limits.validateType(mime);
            if (filename == null || filename.isBlank() || filename.length() > 255)
                return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT, "Некорректное имя файла",
                        Map.of("reason", "AVATAR_FILE_NAME_INVALID")));
            if (key == null || key.isBlank() || key.length() > 512) return Mono.error(AvatarManifestStore.missing());
            return store.find(user, key, operator)
                    .flatMap(upload -> finish(upload, filename, mime, operator))
                    .switchIfEmpty(Mono.defer(() -> operator == null ? replayLegacy(user, key)
                            : Mono.error(AvatarManifestStore.missing())));
        }));
    }

    private Mono<Void> checkUploadPolicy(Operator operator) {
        return operator == null ? policy.requireEnabled() : policy.requireSource();
    }

    public Mono<Void> delete(UUID user) {
        return store.delete(user);
    }

    private Mono<AvatarDto> finish(AvatarManifestStore.Intent upload, String filename, String mime, Operator operator) {
        if (!upload.contentType().equals(mime))
            return Mono.error(new DomainException(DomainStatus.INVALID_ARGUMENT, "Тип не совпадает с заявленным",
                    Map.of("reason", "AVATAR_CONTENT_TYPE_INVALID")));
        if (upload.confirmedAt() != null) {
            return store.published(upload).flatMap(avatar -> objects.readLink(avatar.getObjectKey(),
                    avatar.getObjectVersion()).map(url -> mapper.toAvatarDto(avatar, url)));
        }
        if (!clock.instant().isBefore(upload.expiresAt())) return Mono.error(AvatarManifestStore.missing());
        return objects.inspect(upload, upload.stagingVersion())
                .flatMap(measured -> pin(upload, measured.version())
                        .flatMap(won -> store.find(upload.userId(), upload.stagingKey(), operator)
                                .switchIfEmpty(Mono.error(AvatarManifestStore.missing()))
                                .flatMap(current -> {
                                    if (!measured.version().equals(current.stagingVersion()))
                                        return Mono.error(new DomainException(DomainStatus.UNAVAILABLE,
                                                "Загрузка уже подтверждается"));
                                    return objects.finalVersion(current, measured.version(), won)
                                            .flatMap(version -> objects.prepareDownload(current, version, measured)
                                                    .flatMap(url -> checkUploadPolicy(operator)
                                                            .then(store.publish(current, version, filename, measured.bytes(), operator))
                                                            .map(avatar -> mapper.toAvatarDto(avatar, url))));
                                })));
    }

    private Mono<Boolean> pin(AvatarManifestStore.Intent upload, String version) {
        return upload.stagingVersion() == null ? store.pin(upload, version) : Mono.just(false);
    }

    private Mono<AvatarDto> replayLegacy(UUID user, String key) {
        return avatars.findByUserId(user)
                .filter(avatar -> avatar.getObjectVersion() == null && key.equals(avatar.getObjectKey()))
                .switchIfEmpty(Mono.error(AvatarManifestStore.missing()))
                .flatMap(avatar -> objects.readLink(key, null).map(url -> mapper.toAvatarDto(avatar, url)));
    }

    public Mono<Void> cleanupBatch() {
        return store.expire()
                .thenMany(store.claimCleanup(4))
                .flatMap(item -> objects.cleanup(item)
                        .flatMap(complete -> complete ? store.complete(item) : Mono.empty())
                        .onErrorResume(error -> {
                            log.warn("Очистка аватара будет повторена: {}", error.getClass().getSimpleName());
                            return Mono.empty();
                        }), 4)
                .then();
    }

    @Scheduled(fixedDelayString = "${taska.avatar.cleanup-delay:PT30S}")
    void scheduleCleanup() {
        if (!cleaning.compareAndSet(false, true)) return;
        cleanupBatch().timeout(Duration.ofSeconds(60)).doFinally(signal -> cleaning.set(false))
                .subscribe(ignored -> {}, error -> log.warn("Не удалось выполнить очистку аватаров: {}",
                        error.getClass().getSimpleName()));
    }
}
