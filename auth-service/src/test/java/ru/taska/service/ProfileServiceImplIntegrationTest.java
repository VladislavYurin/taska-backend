package ru.taska.service;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.AbstractIT;
import ru.taska.avatar.AvatarLifecycle;
import ru.taska.avatar.AvatarManifestStore;
import ru.taska.avatar.AvatarUploadPolicy;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.domain.GlobalRole;
import ru.taska.dto.AvatarDto;
import ru.taska.dto.UserProfileDto;
import ru.taska.entity.User;
import ru.taska.entity.UserAvatar;
import ru.taska.entity.UserStatus;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.UserAvatarRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.security.trust.GrpcTenantServiceClient;
import ru.taska.storage.client.StorageClient;
import ru.taska.storage.dto.PresignedUploadResult;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.Map;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("ProfileServiceImpl Integration Tests")
@org.springframework.boot.test.context.SpringBootTest(
        webEnvironment = org.springframework.boot.test.context.SpringBootTest.WebEnvironment.NONE,
        properties = {"spring.grpc.server.port=0", "spring.grpc.server.host=127.0.0.1",
                "taska.avatar.cleanup-delay=PT1H"})
class ProfileServiceImplIntegrationTest extends AbstractIT {

    private static final String CONTENT_TYPE = "image/png";
    private static final String FILE_NAME = "avatar.png";
    private static final byte[] FILE_CONTENT = Base64.getDecoder().decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a0uUAAAAASUVORK5CYII=");
    private static final byte[] WEBP = Base64.getDecoder().decode(
            "UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA");
    public static final String TEST_USER_DISPLAY_NAME = "Test User";
    public static final String TEST_USER_EMAIL = "test@example.com";

    @Autowired
    private ProfileService profileService;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private UserAvatarRepository userAvatarRepository;

    @Autowired
    private StorageClient storageClient;

    @Autowired
    private org.springframework.r2dbc.core.DatabaseClient database;

    @Autowired
    private S3AsyncClient s3AsyncClient;

    @Autowired
    private AvatarLifecycle lifecycle;

    @Autowired
    private AvatarManifestStore manifestStore;

    @MockitoBean
    private AvatarUploadPolicy uploadPolicy;

    private UUID userId;

    @MockitoBean
    private DirectoryMembershipAccess membershipAccess;

    @MockitoBean
    private GrpcTenantServiceClient tenantClient;

    @BeforeEach
    void setUp() {
        s3AsyncClient.putBucketVersioning(request -> request.bucket(BUCKET_NAME).versioningConfiguration(
                config -> config.status(software.amazon.awssdk.services.s3.model.BucketVersioningStatus.ENABLED))).join();
        when(uploadPolicy.requireEnabled()).thenReturn(Mono.empty());
        when(uploadPolicy.availability()).thenReturn(Mono.just(
                new AvatarUploadPolicy.Availability(true, List.of(), false)));
        User user = User.builder()
                .email(TEST_USER_EMAIL)
                .displayName(TEST_USER_DISPLAY_NAME)
                .status(UserStatus.ACTIVE)
                .globalRole(GlobalRole.USER)
                .build();
        userId = userRepository.save(user).block().getId();
    }

    @AfterEach
    void tearDown() {
        userAvatarRepository.deleteAll().block();
        database.sql("DELETE FROM taska.avatar_object_manifest").then().block();
        database.sql("DELETE FROM taska.avatar_object_cleanup").then().block();
        userRepository.deleteAll().block();
    }

    @Test
    void displayNameVersionIsAtomicAndDoesNotRevokeSessions() {
        String boundary = "\uD83D\uDE03".repeat(128);
        User updated = profileService.updateMyProfile(userId, "  " + boundary + "  ").block();
        assertThat(updated.getDisplayName()).isEqualTo(boundary);
        assertThat(updated.getProfileVersion()).isEqualTo(2);
        assertThat(profileService.updateMyProfile(userId, boundary).block().getProfileVersion()).isEqualTo(2);
        StepVerifier.create(profileService.updateMyProfile(userId, boundary + "x"))
                .expectErrorSatisfies(error -> assertThat(((DomainException) error).getDetails())
                        .containsEntry("reason", "DISPLAY_NAME_INVALID")).verify();
        assertThat(userRepository.findById(userId).block().getProfileVersion()).isEqualTo(2);
        Mono.when(profileService.updateMyProfile(userId, "First"),
                profileService.updateMyProfile(userId, "Second")).block();
        User concurrent = userRepository.findById(userId).block();
        assertThat(concurrent.getProfileVersion()).isEqualTo(4);
        assertThat(concurrent.getDisplayName()).isIn("First", "Second");
        assertThat(database.sql("SELECT auth_version FROM taska.users WHERE id=:id").bind("id", userId)
                .map((r,m) -> r.get("auth_version",Long.class)).one().block()).isEqualTo(1);
        database.sql("UPDATE taska.users SET profile_version=1 WHERE id=:id").bind("id",userId).then().block();
        assertThat(userRepository.findById(userId).block().getProfileVersion()).isEqualTo(4);
        // Только собственная PostgreSQL fixture: воспроизводим состояние перед overflow.
        database.sql("ALTER TABLE taska.users DISABLE TRIGGER global_profile_version").then().block();
        try {
            database.sql("UPDATE taska.users SET profile_version=9223372036854775807 WHERE id=:id")
                    .bind("id",userId).then().block();
        } finally {
            database.sql("ALTER TABLE taska.users ENABLE TRIGGER global_profile_version").then().block();
        }
        StepVerifier.create(profileService.updateMyProfile(userId,"Overflow")).expectError().verify();
        User unchanged = userRepository.findById(userId).block();
        assertThat(unchanged.getDisplayName()).isEqualTo(concurrent.getDisplayName());
        assertThat(unchanged.getProfileVersion()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("confirmAvatarUpload: замена аватара — старая запись удалена из БД, старый файл удалён из S3")
    void confirmAvatarUpload_replaceExistingAvatar() {
        String oldObjectKey = uploadFileToS3(FILE_CONTENT);
        AvatarDto firstAvatar = profileService.confirmAvatarUpload(
                userId, oldObjectKey, "old-avatar.png", CONTENT_TYPE
        ).block();

        assertThat(firstAvatar).isNotNull();
        assertThat(storageClient.objectExists(oldObjectKey).block()).isTrue();

        byte[] newContent = java.util.Arrays.copyOf(FILE_CONTENT, FILE_CONTENT.length + 1);
        String newObjectKey = uploadFileToS3(newContent);

        AvatarDto replacedAvatar = profileService.confirmAvatarUpload(
                userId, newObjectKey, "new-avatar.png", CONTENT_TYPE
        ).block();

        assertThat(replacedAvatar).isNotNull();
        assertThat(replacedAvatar.getObjectKey()).isNotEqualTo(newObjectKey);
        assertThat(replacedAvatar.getFileName()).isEqualTo("new-avatar.png");
        assertThat(replacedAvatar.getDownloadUrl()).isNotBlank();

        UserAvatar dbAvatar = userAvatarRepository.findByUserId(userId).block();
        assertThat(dbAvatar).isNotNull();
        assertThat(dbAvatar.getObjectKey()).isEqualTo(replacedAvatar.getObjectKey());
        assertThat(dbAvatar.getObjectVersion()).isEqualTo(replacedAvatar.getObjectVersion());
        assertThat(storageClient.objectExists(firstAvatar.getObjectKey()).block()).isTrue();
        lifecycle.cleanupBatch().block();
        assertThat(storageClient.objectExists(firstAvatar.getObjectKey()).block()).isFalse();
        assertThat(storageClient.objectExists(replacedAvatar.getObjectKey()).block()).isTrue();
        assertThat(storageClient.objectExists(oldObjectKey).block()).isTrue();
    }

    @Test
    @DisplayName("Полный цикл: createUploadUrl → confirm → getUserProfile → delete")
    void fullAvatarLifecycle() throws Exception {
        PresignedUploadResult uploadResult = profileService.createAvatarUploadUrl(
                userId, CONTENT_TYPE, FILE_CONTENT.length
        ).block();

        assertThat(uploadResult).isNotNull();
        assertThat(uploadResult.objectKey()).isNotBlank();
        assertThat(uploadResult.url()).isNotBlank();

        try (var browser = HttpClient.newHttpClient()) {
            var response = browser.send(HttpRequest.newBuilder(URI.create(uploadResult.url()))
                    .header("Content-Type", CONTENT_TYPE)
                    .PUT(HttpRequest.BodyPublishers.ofByteArray(FILE_CONTENT)).build(),
                    HttpResponse.BodyHandlers.discarding());
            assertThat(response.statusCode()).isBetween(200, 299);
        }

        AvatarDto confirmed = profileService.confirmAvatarUpload(
                userId, uploadResult.objectKey(), FILE_NAME, CONTENT_TYPE
        ).block();

        assertThat(confirmed).isNotNull();
        assertThat(confirmed.getObjectKey()).isNotEqualTo(uploadResult.objectKey());
        assertThat(confirmed.getFileName()).isEqualTo(FILE_NAME);
        assertThat(confirmed.getContentType()).isEqualTo(CONTENT_TYPE);
        assertThat(confirmed.getDownloadUrl()).isNotBlank();
        assertThat(confirmed.getCreatedAt()).isNotNull();

        UserProfileDto profile = profileService.getUserProfile(userId).block();

        assertThat(profile).isNotNull();
        assertThat(profile.getAvatar()).isNotNull();
        assertThat(profile.getAvatar().getObjectKey()).isEqualTo(confirmed.getObjectKey());
        assertThat(profile.getAvatar().getDownloadUrl()).isNotBlank();

        String objectKeyToDelete = confirmed.getObjectKey();

        StepVerifier.create(profileService.deleteMyAvatar(userId))
                .verifyComplete();

        UserProfileDto profileAfterDelete = profileService.getUserProfile(userId).block();
        assertThat(profileAfterDelete).isNotNull();
        assertThat(profileAfterDelete.getAvatar()).isNull();

        assertThat(storageClient.objectExists(objectKeyToDelete).block()).isTrue();
        lifecycle.cleanupBatch().block();
        assertThat(storageClient.objectExists(objectKeyToDelete).block()).isFalse();
        StepVerifier.create(profileService.confirmAvatarUpload(userId, uploadResult.objectKey(), FILE_NAME, CONTENT_TYPE))
                .expectErrorMatches(error -> error instanceof DomainException domain
                        && domain.getStatus() == DomainStatus.NOT_FOUND).verify();
    }

    @Test
    @DisplayName("confirmAvatarUpload: файл превышает лимит — не публикуется и очищается после истечения срока")
    void oversizedUploadIsCleanedAfterExpiry() {
        byte[] oversizedContent = new byte[2_097_153];
        String objectKey = uploadFileToS3(oversizedContent);
        assertThat(storageClient.objectExists(objectKey).block()).isTrue();

        StepVerifier.create(profileService.confirmAvatarUpload(
                        userId, objectKey, "big-avatar.png", CONTENT_TYPE))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(DomainException.class);
                    DomainException ex = (DomainException) error;
                    assertThat(ex.getStatus()).isEqualTo(DomainStatus.INVALID_ARGUMENT);
                    assertThat(ex.getDetails()).containsEntry("reason", "AVATAR_SIZE_INVALID")
                            .containsEntry("maxSizeBytes", "2000000");
                })
                .verify();

        assertThat(storageClient.objectExists(objectKey).block()).isTrue();
        assertThat(userAvatarRepository.findByUserId(userId).block()).isNull();
        expire(objectKey);
        lifecycle.cleanupBatch().block();
        assertThat(storageClient.objectExists(objectKey).block()).isFalse();
    }

    @Test
    void actualDecimalBoundaryIsCheckedBeforeReplacingExistingAvatar() {
        String originalKey = uploadFileToS3(FILE_CONTENT);
        var original = profileService.confirmAvatarUpload(userId, originalKey, FILE_NAME, CONTENT_TYPE).block();
        String oversizedKey = uploadFileToS3(new byte[2_000_001]);
        StepVerifier.create(profileService.confirmAvatarUpload(userId, oversizedKey, FILE_NAME, CONTENT_TYPE))
                .expectErrorSatisfies(error -> assertThat(((DomainException) error).getDetails())
                        .containsEntry("reason", "AVATAR_SIZE_INVALID").containsEntry("maxSizeBytes", "2000000"))
                .verify();
        assertThat(userAvatarRepository.findByUserId(userId).block().getId()).isEqualTo(original.getId());
        assertThat(storageClient.objectExists(originalKey).block()).isTrue();
        String boundaryKey = uploadFileToS3(java.util.Arrays.copyOf(FILE_CONTENT, 2_000_000));
        assertThat(profileService.confirmAvatarUpload(userId, boundaryKey, FILE_NAME, CONTENT_TYPE)
                .block().getSizeBytes()).isEqualTo(2_000_000);
    }

    @Test
    @DisplayName("confirmAvatarUpload: объект не существует в S3 — ошибка, запись не создана")
    void confirmAvatarUpload_objectNotInS3_error() {
        String nonExistentKey = UUID.randomUUID().toString();

        StepVerifier.create(profileService.confirmAvatarUpload(
                        userId, nonExistentKey, "ghost.png", CONTENT_TYPE))
                .expectError()
                .verify();

        assertThat(userAvatarRepository.findByUserId(userId).block()).isNull();
    }

    /**
     * Проверяет чтение профилей из настоящей БД, обогащение аватара
     * подписанным URL через настроенное S3-хранилище и сохранение
     * порядка запрошенных пользователей.
     *
     * <p>Tenant-контекст и успешные проверки membership заданы
     * тестовыми объектами. Проверка JWT, mTLS и фактического
     * членства через tenant-service в этот тест не входит.
     */
    @Test
    @DisplayName(
            "getUserDetailsByIds: возвращает профили в порядке запроса, "
            + "обогащает существующий аватар и сохраняет отсутствие аватара"
    )
    void getUserDetailsByIds_shouldReturnEnrichedUserDetailsInOrder() {
        String objectKey = "avatars/" + userId + "/" + UUID.randomUUID();
        putObjectDirect(objectKey, FILE_CONTENT);

        UserAvatar avatar = new UserAvatar();
        avatar.setUserId(userId);
        avatar.setObjectKey(objectKey);
        avatar.setFileName(FILE_NAME);
        avatar.setContentType(CONTENT_TYPE);
        avatar.setSizeBytes((long) FILE_CONTENT.length);
        avatar.setCreatedAt(Instant.now());

        userAvatarRepository.save(avatar).block();

        User userWithoutAvatar = User.builder()
                .email("noavatar@example.com")
                .displayName("No Avatar User")
                .status(UserStatus.ACTIVE)
                .globalRole(GlobalRole.USER)
                .build();

        User savedUser = userRepository.save(userWithoutAvatar).block();
        assertThat(savedUser).isNotNull();

        UUID user2Id = savedUser.getId();
        UUID tenantId = UUID.randomUUID();
        String tenantIdValue = tenantId.toString();
        List<UUID> requestedIds = List.of(userId, user2Id);

        // Текущий пользователь — первый пользователь,
        VerifiedTenantContext verifiedContext = mock(VerifiedTenantContext.class);

        when(verifiedContext.tenantId()).thenReturn(tenantIdValue);
        when(verifiedContext.actorId()).thenReturn(userId.toString());
        when(verifiedContext.scopes()).thenReturn(Set.of("read"));

        when(membershipAccess.check(
                argThat(user -> user != null && userId.equals(user.getId())),
                eq(tenantIdValue)
        )).thenReturn(Mono.empty());

        var batchBuilder = MembershipValidationBatch.newBuilder()
                .setTenantId(tenantIdValue).setTenantMembershipVersion("1");

        for (UUID requestedId : requestedIds) {
            batchBuilder.addItems(
                    MembershipValidation.newBuilder()
                            .setUserId(requestedId.toString())
                            .setFound(true)
                            .setMembership(
                                    MembershipSnapshot.newBuilder()
                                            .setTenantId(tenantIdValue).setTenantMembershipVersion("1")
                                            .setUserId(requestedId.toString())
                                            .setState(
                                                    Membership.StateValue.STATE_ACTIVE
                                            )
                            )
            );
        }

        when(tenantClient.batchValidateMemberships(
                tenantIdValue,
                requestedIds
        )).thenReturn(Mono.just(batchBuilder.build()));

        StepVerifier.create(
                        profileService.getUserDetailsByIds(requestedIds)
                                .contextWrite(context -> context.put(
                                        VerifiedTenantContext.class,
                                        verifiedContext
                                ))
                )
                .assertNext(dto -> {
                    assertThat(dto.userId()).isEqualTo(userId);
                    assertThat(dto.displayName()).isEqualTo(TEST_USER_DISPLAY_NAME);
                    assertThat(dto.email()).isEqualTo(TEST_USER_EMAIL);

                    assertThat(dto.avatar()).isNotNull();
                    assertThat(dto.avatar().getId()).isNotNull();
                    assertThat(dto.avatar().getFileName()).isEqualTo(FILE_NAME);
                    assertThat(dto.avatar().getContentType()).isEqualTo(CONTENT_TYPE);
                    assertThat(dto.avatar().getSizeBytes())
                            .isEqualTo((long) FILE_CONTENT.length);
                    assertThat(dto.avatar().getDownloadUrl())
                            .isNotBlank()
                            .contains(BUCKET_NAME)
                            .contains("http");
                })
                .assertNext(dto -> {
                    assertThat(dto.userId()).isEqualTo(user2Id);
                    assertThat(dto.displayName()).isEqualTo("No Avatar User");
                    assertThat(dto.email()).isEqualTo("noavatar@example.com");
                    assertThat(dto.avatar()).isNull();
                })
                .verifyComplete();

        verify(membershipAccess).check(
                argThat(user -> user != null && userId.equals(user.getId())),
                eq(tenantIdValue)
        );
        verify(tenantClient).batchValidateMemberships(
                tenantIdValue,
                requestedIds
        );
    }

    @Test
    void nativeForeignAvatarRequiresCurrentDirectoryMembership() {
        String key = uploadFileToS3(FILE_CONTENT);
        var published = profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE).block();
        UUID actor = createOtherUser();
        String tenant = UUID.randomUUID().toString();
        VerifiedTenantContext context = mock(VerifiedTenantContext.class);
        when(context.actorId()).thenReturn(actor.toString());
        when(context.tenantId()).thenReturn(tenant);
        when(context.scopes()).thenReturn(Set.of("read"));
        when(membershipAccess.check(argThat(user -> user != null && actor.equals(user.getId())), eq(tenant)))
                .thenReturn(Mono.empty());
        var target = MembershipValidation.newBuilder().setUserId(userId.toString()).setFound(true)
                .setMembership(MembershipSnapshot.newBuilder().setTenantId(tenant).setUserId(userId.toString())
                        .setTenantMembershipVersion("1")
                        .setState(Membership.StateValue.STATE_ACTIVE));
        when(tenantClient.batchValidateMemberships(tenant, List.of(userId)))
                .thenReturn(Mono.just(MembershipValidationBatch.newBuilder().setTenantId(tenant).setTenantMembershipVersion("1").addItems(target).build()));
        assertThat(profileService.getAvatarDownloadUrl(userId)
                .contextWrite(c -> c.put(VerifiedTenantContext.class, context)).block()).isNotBlank();
        var valid = MembershipValidationBatch.newBuilder().setTenantId(tenant).setTenantMembershipVersion("1").addItems(target).build();
        var otherTenant = UUID.randomUUID().toString();
        for (var inconsistent : List.of(
                valid.toBuilder().clearItems().build(),
                valid.toBuilder().setItems(0, target.clone().setFound(false)).build(),
                valid.toBuilder().clearTenantMembershipVersion().setItems(0,
                        target.clone().setMembership(target.getMembership().toBuilder()
                                .clearTenantMembershipVersion())).build(),
                valid.toBuilder().setTenantId(otherTenant).build(),
                valid.toBuilder().setItems(0, target.clone().setUserId(actor.toString())).build(),
                valid.toBuilder().setItems(0, target.clone().clearMembership()).build(),
                valid.toBuilder().setItems(0, target.clone().setMembership(
                        target.getMembership().toBuilder().setTenantId(otherTenant))).build(),
                valid.toBuilder().setItems(0, target.clone().setMembership(
                        target.getMembership().toBuilder().setUserId(actor.toString()))).build(),
                valid.toBuilder().setTenantMembershipVersion("2").build())) {
            when(tenantClient.batchValidateMemberships(tenant, List.of(userId)))
                    .thenReturn(Mono.just(inconsistent));
            StepVerifier.create(profileService.getAvatarDownloadUrl(userId)
                            .contextWrite(c -> c.put(VerifiedTenantContext.class, context)))
                    .expectErrorSatisfies(error -> assertThat(((DomainException) error).getStatus())
                            .isEqualTo(DomainStatus.UNAVAILABLE)).verify();
        }
        when(tenantClient.batchValidateMemberships(tenant, List.of(userId)))
                .thenReturn(Mono.just(MembershipValidationBatch.newBuilder().setTenantId(tenant).setTenantMembershipVersion("1")
                        .addItems(target.setFound(false).clearMembership()).build()));
        StepVerifier.create(profileService.getAvatarDownloadUrl(userId)
                        .contextWrite(c -> c.put(VerifiedTenantContext.class, context)))
                .expectErrorSatisfies(error -> assertThat(((DomainException) error).getStatus())
                        .isEqualTo(DomainStatus.NOT_FOUND)).verify();
        assertThat(storageClient.objectExists(published.getObjectKey()).block()).isTrue();
        assertThat(userAvatarRepository.findByUserId(userId).block().getObjectKey())
                .isEqualTo(published.getObjectKey());
    }

    @Test
    void foreignAvatarCannotBeConfirmedOrDeleted() {
        String key = uploadFileToS3(FILE_CONTENT);
        profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE).block();
        UUID otherId = createOtherUser();
        StepVerifier.create(profileService.confirmAvatarUpload(otherId, key, FILE_NAME, CONTENT_TYPE))
                .expectErrorMatches(error -> error instanceof DomainException domain && domain.getStatus() == DomainStatus.NOT_FOUND)
                .verify();
        assertThat(userAvatarRepository.findByUserId(otherId).block()).isNull();
        profileService.deleteMyAvatar(otherId).block();
        assertThat(storageClient.objectExists(key).block()).isTrue();
        assertThat(profileService.getAvatarDownloadUrl(userId).block()).isNotBlank();
    }

    @Test
    void confirmingSameKeyKeepsObjectAndRecord() {
        String key = uploadFileToS3(FILE_CONTENT);
        var first = profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE).block();
        putObjectDirect(key, java.util.Arrays.copyOf(FILE_CONTENT, FILE_CONTENT.length + 1));
        var second = profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE).block();
        assertThat(second.getId()).isEqualTo(first.getId());
        assertThat(second.getObjectVersion()).isEqualTo(first.getObjectVersion());
        assertThat(second.getSizeBytes()).isEqualTo(FILE_CONTENT.length);
        assertThat(s3AsyncClient.listObjectVersions(r -> r.bucket(BUCKET_NAME).prefix(first.getObjectKey()))
                .join().versions()).hasSize(1);
        assertThat(profileService.getAvatarDownloadUrl(userId).block()).isNotBlank();
    }

    @Test
    void confirmReturnsNotFoundForRetiredAvatarEvenWhileItsObjectExists() {
        String oldKey = uploadFileToS3(FILE_CONTENT);
        var old = profileService.confirmAvatarUpload(userId, oldKey, FILE_NAME, CONTENT_TYPE).block();
        String nextKey = uploadFileToS3(FILE_CONTENT);
        var next = profileService.confirmAvatarUpload(userId, nextKey, FILE_NAME, CONTENT_TYPE).block();
        assertRetiredConfirmationDenied(oldKey, old);
        assertThat(profileService.getUserProfile(userId).block().getAvatar().getId()).isEqualTo(next.getId());

        profileService.deleteMyAvatar(userId).block();
        assertRetiredConfirmationDenied(nextKey, next);
        assertThat(profileService.getUserProfile(userId).block().getAvatar()).isNull();
    }

    @Test
    void acceptsWebpButRejectsRiffWithAnotherFormat() {
        String mime = "image/webp";
        String filename = "avatar.webp";
        String key = profileService.createAvatarUploadUrl(userId, mime, WEBP.length).block().objectKey();
        putObjectDirect(key, WEBP, mime);
        var saved = profileService.confirmAvatarUpload(userId, key, filename, mime).block();
        assertThat(saved.getContentType()).isEqualTo(mime);

        byte[] otherRiff = WEBP.clone();
        otherRiff[8] = 'W';
        otherRiff[9] = 'A';
        otherRiff[10] = 'V';
        otherRiff[11] = 'E';
        String otherKey = profileService.createAvatarUploadUrl(userId, mime, otherRiff.length).block().objectKey();
        putObjectDirect(otherKey, otherRiff, mime);
        StepVerifier.create(profileService.confirmAvatarUpload(userId, otherKey, filename, mime))
                .expectErrorSatisfies(error -> assertThat(((DomainException) error).getDetails())
                        .containsEntry("reason", "AVATAR_CONTENT_TYPE_INVALID"))
                .verify();
        assertThat(profileService.getUserProfile(userId).block().getAvatar().getId()).isEqualTo(saved.getId());
    }

    @Test
    void completedStagingCleanupIsNotEnqueuedAgainAfterAvatarRetirement() {
        String key = uploadFileToS3(FILE_CONTENT);
        var avatar = profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE).block();
        putObjectDirect(key, FILE_CONTENT);
        expire(key);

        manifestStore.expire().block();
        manifestStore.expire().block();
        assertThat(cleanupEntries(key)).isEqualTo(1);
        lifecycle.cleanupBatch().block();
        assertThat(cleanupEntries(key)).isZero();
        assertThat(s3AsyncClient.listObjectVersions(r -> r.bucket(BUCKET_NAME).prefix(key)).join().versions())
                .isEmpty();
        assertThat(storageClient.objectExists(avatar.getObjectKey()).block()).isTrue();

        profileService.deleteMyAvatar(userId).block();
        manifestStore.expire().block();
        assertThat(cleanupEntries(key)).isZero();
        assertThat(cleanupEntries(avatar.getObjectKey())).isEqualTo(1);
        lifecycle.cleanupBatch().block();
        assertThat(storageClient.objectExists(avatar.getObjectKey()).block()).isFalse();
    }

    @Test
    void onlyOneConcurrentIntentReplacesAnAvatarGeneration() {
        String first = uploadFileToS3(FILE_CONTENT);
        String second = uploadFileToS3(FILE_CONTENT);
        var outcome = Mono.zip(
                profileService.confirmAvatarUpload(userId, first, FILE_NAME, CONTENT_TYPE).materialize(),
                profileService.confirmAvatarUpload(userId, second, FILE_NAME, CONTENT_TYPE).materialize()).block();
        var results = List.of(outcome.getT1(), outcome.getT2());
        var winners = results.stream().filter(result -> result.hasValue()).toList();
        var failures = results.stream().filter(result -> result.isOnError()).toList();
        assertThat(winners).hasSize(1);
        assertThat(failures).hasSize(1);
        assertThat(((DomainException) failures.getFirst().getThrowable()).getStatus()).isEqualTo(DomainStatus.NOT_FOUND);
        assertThat(userAvatarRepository.findByUserId(userId).block().getId())
                .isEqualTo(winners.getFirst().get().getId());
    }

    @Test
    void storedLegacyKeyCanBeConfirmedAgainAndIsUnique() {
        String legacyKey = UUID.randomUUID().toString();
        putObjectDirect(legacyKey, FILE_CONTENT);
        UserAvatar avatar = new UserAvatar();
        avatar.setUserId(userId);
        avatar.setObjectKey(legacyKey);
        avatar.setFileName(FILE_NAME);
        avatar.setContentType(CONTENT_TYPE);
        avatar.setSizeBytes((long) FILE_CONTENT.length);
        var stored = userAvatarRepository.save(avatar).block();
        assertThat(profileService.confirmAvatarUpload(userId, legacyKey, FILE_NAME, CONTENT_TYPE).block().getId())
                .isEqualTo(stored.getId());
        assertThat(storageClient.objectExists(legacyKey).block()).isTrue();
        avatar.setId(null);
        avatar.setUserId(createOtherUser());
        StepVerifier.create(userAvatarRepository.save(avatar))
                .expectError(org.springframework.dao.DataIntegrityViolationException.class).verify();
    }

    @Test
    void flagOffRejectsPendingAndRepeatedConfirmationWithoutChangingActiveAvatar() {
        String firstKey = uploadFileToS3(FILE_CONTENT);
        var original = profileService.confirmAvatarUpload(userId, firstKey, FILE_NAME, CONTENT_TYPE).block();
        String nextKey = uploadFileToS3(FILE_CONTENT);
        var disabled = new DomainException(DomainStatus.PERMISSION_DENIED, "CAPABILITY_DISABLED",
                Map.of("code", "CAPABILITY_DISABLED", "disabledFlags", "AVATAR_UPLOAD"));
        when(uploadPolicy.requireEnabled()).thenReturn(Mono.error(disabled));
        when(uploadPolicy.availability()).thenReturn(Mono.just(
                new AvatarUploadPolicy.Availability(false, List.of("AVATAR_UPLOAD"), false)));
        for (String key : List.of(firstKey, nextKey)) {
            StepVerifier.create(profileService.confirmAvatarUpload(userId, key, FILE_NAME, CONTENT_TYPE))
                    .expectErrorSatisfies(error -> assertThat(((DomainException) error).getDetails())
                            .containsEntry("code", "CAPABILITY_DISABLED")).verify();
        }
        var whileOff = profileService.getUserProfile(userId).block();
        assertThat(whileOff.getAvatar().getId()).isEqualTo(original.getId());
        assertThat(whileOff.getAvatarUpload().allowed()).isFalse();
        when(uploadPolicy.requireEnabled()).thenReturn(Mono.empty());
        var next = profileService.confirmAvatarUpload(userId, nextKey, FILE_NAME, CONTENT_TYPE).block();
        assertThat(next.getId()).isNotEqualTo(original.getId());
    }

    private void expire(String key) {
        database.sql("""
                UPDATE taska.avatar_object_manifest
                SET put_until=now()-interval '10 minutes',expires_at=now()-interval '2 minutes'
                WHERE staging_key=:key
                """).bind("key", key).then().block();
    }

    private void assertRetiredConfirmationDenied(String stagingKey, AvatarDto avatar) {
        assertThat(storageClient.objectExists(avatar.getObjectKey()).block()).isTrue();
        StepVerifier.create(profileService.confirmAvatarUpload(userId, stagingKey, FILE_NAME, CONTENT_TYPE))
                .expectErrorMatches(error -> error instanceof DomainException domain
                        && domain.getStatus() == DomainStatus.NOT_FOUND)
                .verify();
    }

    private long cleanupEntries(String key) {
        return database.sql("SELECT count(*) AS entries FROM taska.avatar_object_cleanup WHERE object_key=:key")
                .bind("key", key).map((row, metadata) -> row.get("entries", Long.class)).one().block();
    }

    private UUID createOtherUser() {
        return userRepository.save(User.builder().email("other@example.com")
                .displayName("Other").status(UserStatus.ACTIVE).globalRole(GlobalRole.USER).build()).block().getId();
    }

    private String uploadFileToS3(byte[] content) {
        String objectKey = profileService.createAvatarUploadUrl(userId, CONTENT_TYPE,
                Math.min(content.length, 2_000_000)).block().objectKey();
        putObjectDirect(objectKey, content);
        return objectKey;
    }

    private void putObjectDirect(String objectKey, byte[] content) {
        putObjectDirect(objectKey, content, CONTENT_TYPE);
    }

    private void putObjectDirect(String objectKey, byte[] content, String contentType) {
        s3AsyncClient.putObject(
                PutObjectRequest.builder()
                        .bucket(BUCKET_NAME)
                        .key(objectKey)
                        .contentType(contentType)
                        .contentLength((long) content.length)
                        .build(),
                AsyncRequestBody.fromBytes(content)
        ).join();
    }
}
