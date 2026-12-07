package ru.taska.avatar;

import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.storage.client.StorageClient;
import ru.taska.storage.config.StorageProperties;
import ru.taska.storage.dto.PresignedUploadResult;
import ru.taska.storage.versioned.S3UploadObjects;
import ru.taska.storage.versioned.S3VersionedObjects;
import ru.taska.storage.versioned.VersionedObjects.Measurement;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

/** Операции выполняются только для ключей из сохранённого манифеста аватара. */
@Component
public final class AvatarObjects {
    private static final Duration IO_TIMEOUT = Duration.ofSeconds(5);
    private final S3AsyncClient s3;
    private final S3Presigner presigner;
    private final StorageProperties properties;
    private final StorageClient legacy;
    private final AvatarLimits limits;
    private final S3VersionedObjects versions;
    private final S3UploadObjects uploads;

    public AvatarObjects(S3AsyncClient s3, S3Presigner presigner, StorageProperties properties,
                         StorageClient legacy, AvatarLimits limits) {
        this.s3 = s3;
        this.presigner = presigner;
        this.properties = properties;
        this.legacy = legacy;
        this.limits = limits;
        this.versions = new S3VersionedObjects(s3, properties.getBucket(), IO_TIMEOUT,
                key -> key.startsWith("global/users/") || key.startsWith("avatars/")
                        || key.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"));
        this.uploads = new S3UploadObjects(s3, presigner, versions, properties.getBucket(), Clock.systemUTC());
    }

    public Mono<PresignedUploadResult> presign(AvatarManifestStore.Intent intent) {
        return uploads.presign(intent.stagingKey(), intent.contentType(), intent.expectedBytes(), intent.putUntil())
                .map(cap -> new PresignedUploadResult(intent.stagingKey(), cap.url(),
                        Math.max(0, Duration.between(Clock.systemUTC().instant(), intent.putUntil()).getSeconds() - 1)))
                .transform(AvatarObjects::storageErrors);
    }

    public Mono<Measurement> inspect(AvatarManifestStore.Intent intent, String version) {
        return head(intent.stagingKey(), version)
                .flatMap(head -> {
                    if (head.contentLength() == null) return Mono.error(unavailable());
                    limits.validate(head.contentType(), head.contentLength());
                    if (!intent.contentType().equals(head.contentType())) return Mono.error(invalidType());
                    if (head.contentLength() != intent.expectedBytes()) return Mono.error(new DomainException(
                            DomainStatus.INVALID_ARGUMENT, "Размер файла отличается от заявленного",
                            Map.of("reason", "AVATAR_SIZE_MISMATCH", "maxSizeBytes", Long.toString(limits.maxSizeBytes()))));
                    if (head.versionId() == null || head.versionId().isBlank() || "null".equals(head.versionId())
                            || version != null && !version.equals(head.versionId()))
                        return Mono.error(unavailable());
                    String pinned = head.versionId();
                    return verifySignature(intent, pinned)
                            .then(Mono.defer(() -> versions.measure(intent.stagingKey(), pinned, limits.maxSizeBytes())));
                });
    }

    public Mono<String> finalVersion(AvatarManifestStore.Intent intent, String stagingVersion, boolean mayCopy) {
        return Mono.defer(() -> mayCopy
                        ? uploads.copyPinned(intent.stagingKey(), stagingVersion, intent.objectKey(),
                                intent.id().toString(), intent.contentType())
                        : uploads.existingFinal(intent.objectKey(), stagingVersion, intent.id().toString()))
                .switchIfEmpty(Mono.error(unavailable()))
                .transform(AvatarObjects::storageErrors);
    }

    public Mono<String> prepareDownload(AvatarManifestStore.Intent intent, String version, Measurement staging) {
        return versions.measure(intent.objectKey(), version, limits.maxSizeBytes())
                .flatMap(actual -> {
                    if (actual.bytes() != staging.bytes() || !actual.contentType().equals(staging.contentType())
                            || !actual.checksumSha256().equals(staging.checksumSha256()))
                        return Mono.error(unavailable());
                    return sign(intent.objectKey(), version);
                });
    }

    public Mono<String> readLink(String key, String version) {
        if (version == null) return legacy.createPresignedDownloadUrl(key);
        return head(key, version).then(sign(key, version));
    }

    public Mono<Boolean> cleanup(AvatarManifestStore.Cleanup task) {
        if (task.version() != null) return versions.deleteVersion(task.key(), task.version()).thenReturn(true);
        if (task.key().startsWith("global/users/")) return versions.purgeKey(task.key());
        return Mono.fromFuture(() -> s3.getBucketVersioning(b -> b.bucket(properties.getBucket())))
                .timeout(IO_TIMEOUT)
                .flatMap(versioning -> versioning.status() == BucketVersioningStatus.ENABLED
                        || versioning.status() == BucketVersioningStatus.SUSPENDED
                        ? versions.purgeKey(task.key())
                        : legacy.deleteObject(task.key()).then(legacy.objectExists(task.key())).map(present -> !present))
                .transform(AvatarObjects::storageErrors);
    }

    private Mono<HeadObjectResponse> head(String key, String version) {
        return Mono.fromFuture(() -> s3.headObject(b -> b.bucket(properties.getBucket()).key(key).versionId(version)))
                .timeout(IO_TIMEOUT).transform(AvatarObjects::storageErrors);
    }

    private Mono<Void> verifySignature(AvatarManifestStore.Intent intent, String version) {
        return Mono.fromFuture(() -> s3.getObject(
                        b -> b.bucket(properties.getBucket()).key(intent.stagingKey())
                                .versionId(version).range("bytes=0-11"), AsyncResponseTransformer.toBytes()))
                .timeout(IO_TIMEOUT)
                .flatMap(body -> {
                    if (!version.equals(body.response().versionId())) return Mono.error(unavailable());
                    String prefix = HexFormat.of().formatHex(body.asByteArray());
                    boolean matches = switch (intent.contentType()) {
                        case "image/jpeg" -> prefix.startsWith("ffd8ff");
                        case "image/png" -> prefix.startsWith("89504e470d0a1a0a");
                        case "image/webp" -> prefix.length() >= 24 && prefix.startsWith("52494646")
                                && prefix.startsWith("57454250", 16);
                        default -> false;
                    };
                    return matches ? Mono.<Void>empty() : Mono.<Void>error(invalidType());
                }).transform(AvatarObjects::storageErrors);
    }

    private Mono<String> sign(String key, String version) {
        return Mono.fromCallable(() -> presigner.presignGetObject(GetObjectPresignRequest.builder()
                        .signatureDuration(properties.getPresignedUrlTtl())
                        .getObjectRequest(b -> b.bucket(properties.getBucket()).key(key).versionId(version))
                        .build()).url().toString())
                .subscribeOn(Schedulers.boundedElastic()).transform(AvatarObjects::storageErrors);
    }

    private static <T> Mono<T> storageErrors(Mono<T> source) {
        return source.onErrorMap(error -> {
            if (error instanceof DomainException) return error;
            if (error instanceof S3Exception s3 && s3.statusCode() == 404) return AvatarManifestStore.missing();
            return unavailable();
        });
    }

    private static DomainException invalidType() {
        return new DomainException(DomainStatus.INVALID_ARGUMENT, "Файл не соответствует типу аватара",
                Map.of("reason", "AVATAR_CONTENT_TYPE_INVALID"));
    }

    private static DomainException unavailable() {
        return new DomainException(DomainStatus.UNAVAILABLE, "Хранилище аватаров недоступно");
    }
}
