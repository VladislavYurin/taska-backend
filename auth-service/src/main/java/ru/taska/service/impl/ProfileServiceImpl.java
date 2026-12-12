package ru.taska.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.avatar.AvatarLifecycle;
import ru.taska.avatar.AvatarLimits;
import ru.taska.avatar.AvatarObjects;
import ru.taska.avatar.AvatarUploadPolicy;
import ru.taska.dto.AvatarDto;
import ru.taska.dto.UserDetailsDto;
import ru.taska.dto.UserProfileDto;
import ru.taska.entity.User;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.ProfileMapper;
import ru.taska.repository.UserAvatarRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.security.trust.GrpcTenantServiceClient;
import ru.taska.service.DirectoryAccess;
import ru.taska.service.DirectoryMembershipAccess;
import ru.taska.service.ProfileService;
import ru.taska.storage.dto.PresignedUploadResult;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProfileServiceImpl implements ProfileService {

    private final UserRepository userRepository;
    private final UserAvatarRepository userAvatarRepository;
    private final AvatarObjects avatarObjects;
    private final AvatarLifecycle lifecycle;
    private final AvatarUploadPolicy uploadPolicy;
    private final AvatarLimits avatarLimits;
    private final ProfileMapper profileMapper;
    private final DirectoryMembershipAccess membership;
    private final DirectoryAccess access;
    private final ObjectProvider<GrpcTenantServiceClient> grpcTenantServiceClientsProvider;
    private static final int MEMBERSHIP_BATCH_SIZE = 100;

    @Override
    public Mono<User> updateMyProfile(UUID actorUserId, String displayName) {
        return Mono.defer(() -> userRepository.updateDisplayName(actorUserId, ru.taska.util.DisplayNames.normalize(displayName)))
                .switchIfEmpty(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "User not found")));
    }

    @Override
    public Mono<String> getAvatarDownloadUrl(UUID actorUserId) {
        return readableAvatarOwner(actorUserId)
                .then(Mono.defer(() -> userAvatarRepository.findByUserId(actorUserId)))
                .flatMap(avatar -> avatarObjects.readLink(avatar.getObjectKey(), avatar.getObjectVersion()));
    }

    /** Чужой глобальный аватар доступен native actor только через текущий tenant directory. */
    private Mono<User> readableAvatarOwner(UUID target) {
        return Mono.deferContextual(context -> {
            if (!context.hasKey(VerifiedTenantContext.class)) return verifyUserExists(target);
            var verified = VerifiedTenantContext.require(context);
            if (target.toString().equals(verified.actorId())) return verifyUserExists(target);
            if (verified.actorId() == null || verified.tenantId() == null)
                return Mono.error(new DomainException(DomainStatus.NOT_FOUND, "Resource not found"));
            return getUserDetailsByIds(List.of(target))
                    .next()
                    .switchIfEmpty(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "Resource not found")))
                    .then(verifyUserExists(target));
        });
    }

    @Override
    public Mono<PresignedUploadResult> createAvatarUploadUrl(UUID actorUserId, String contentType, long sizeBytes) {
        return lifecycle.initiate(actorUserId, contentType, sizeBytes);
    }

    @Override
    public Mono<UserProfileDto> getUserProfile(UUID userId) {
        return verifyUserExists(userId).then(Mono.defer(() -> {
            var avatar = userAvatarRepository.findByUserId(userId)
                    .flatMap(row -> avatarObjects.readLink(row.getObjectKey(), row.getObjectVersion())
                            .map(url -> UserProfileDto.builder().avatar(profileMapper.toAvatarDto(row, url))))
                    .switchIfEmpty(Mono.fromSupplier(UserProfileDto::builder))
                    .onErrorReturn(UserProfileDto.builder().avatarUnavailable(true));
            return Mono.zip(avatar, uploadPolicy.availability(), (profile, policy) -> profile
                    .avatarUpload(policy)
                    .maxAvatarBytes(avatarLimits.maxSizeBytes())
                    .build());
        }));
    }

    @Override
    public Mono<AvatarDto> confirmAvatarUpload(UUID actorUserId, String objectKey, String fileName, String contentType) {
        return lifecycle.confirm(actorUserId, objectKey, fileName, contentType);
    }

    @Override
    public Mono<Void> deleteMyAvatar(UUID actorUserId) {
        return lifecycle.delete(actorUserId);
    }

    /**
     * Возвращает данные пользователей по переданным идентификаторам.
     * Пользователи, которые не найдены в базе данных, не включаются в результат.
     * <p>
     * Алгоритм метода:
     * <li>
     *     Имеет пользователь, который послал запрос, право выполнять запрос
     * </li>
     * <li>
     *     Находится пользователь, выполнивший запрос, в tenant с которого выполняет запрос
     * </li>
     * <li>
     *     Выполняется запрос в grpcTenantServiceClient, после чего проверяется, находятся ли запрошенные пользователи в том же tenant, что и пользователь, выполнивший запрос
     * </li>
     * <li>
     *     Если до, то запрашивается остальная информация и формируется ответ, иначе формируется ошибка RESOURCE_NOT_FOUND
     * </li>
     *
     * <p>
     * Метод автоматически удаляет дубликаты из входного списка {@code userIds} и сохраняет
     * исходный порядок найденных пользователей при возврате результата.
     * Если {@code userIds} равен {@code null} или пуст, возвращает пустой результат.
     */
    @Override
    public Flux<UserDetailsDto> getUserDetailsByIds(List<UUID> userIds) {

        return Flux.deferContextual(context -> {
            if (!context.hasKey(VerifiedTenantContext.class))
                return Mono.error(new DomainException(
                        DomainStatus.UNAUTHENTICATED,
                        "Verified tenant context is required"
                ));

            VerifiedTenantContext verifiedTenantContext = VerifiedTenantContext.require(context);
            String tenantId = verifiedTenantContext.tenantId();
            String actorId = verifiedTenantContext.actorId();

            if (actorId == null || actorId.isBlank() || !verifiedTenantContext.scopes().contains("read")) {
                return Flux.error(new DomainException(
                        DomainStatus.PERMISSION_DENIED,
                        "Tenant directory read access is required"
                ));
            }

            return access.requireActor(parseResponseUuid(actorId), false)
                    .flatMapMany(user ->
                            membership.check(user, tenantId)
                                    .thenMany(Flux.defer(() -> {
                                                GrpcTenantServiceClient grpcTenantServiceClient = grpcTenantServiceClientsProvider.getIfAvailable();
                                                if (grpcTenantServiceClient == null) {
                                                    return Mono.error(new DomainException(
                                                            DomainStatus.UNAVAILABLE,
                                                            "Tenant membership verification is unavailable"
                                                    ));
                                                }
                                                if (userIds == null || userIds.isEmpty()) {
                                                            return Flux.empty();
                                                        }
                                                List<UUID> distinctIds = userIds.stream()
                                                                .distinct()
                                                                .toList();
                                                return Flux.fromIterable(distinctIds)
                                                        .buffer(MEMBERSHIP_BATCH_SIZE)
                                                        .concatMap(uuids ->
                                                                        grpcTenantServiceClient.batchValidateMemberships(tenantId, uuids)
                                                                                .map(batch -> DirectoryMembershipAccess.checkedBatch(tenantId, uuids, batch))
                                                                                .switchIfEmpty(Mono.error(new DomainException(
                                                                                        DomainStatus.UNAVAILABLE,
                                                                                        "Tenant service returned no membership batch"
                                                                                )))
                                                                , 0
                                                        )
                                                        .any(membershipBatch ->
                                                                membershipBatch.getItemsList()
                                                                        .stream()
                                                                        .anyMatch(membership -> {
                                                                            var state = membership.getMembership().getState();
                                                                            return !membership.getFound() ||
                                                                                   (state != Membership.StateValue.STATE_ACTIVE &&
                                                                                    state != Membership.StateValue.STATE_SUSPENDED);
                                                                        })
                                                        )
                                                        .flatMapMany(hasForbidden -> {
                                                            if (hasForbidden) {
                                                                return Flux.error(new DomainException(
                                                                        DomainStatus.NOT_FOUND,
                                                                        "Resource not found",
                                                                        Map.of("reason", "RESOURCE_NOT_FOUND")
                                                                ));
                                                            }
                                                            return userRepository.findUsersWithAvatars(distinctIds)
                                                                    .collectMap(UserDetailsDto::userId)
                                                                    .flatMapMany(usersMap -> filterFoundUsersInOrder(usersMap, distinctIds))
                                                                    .flatMapSequential(this::enrichWithAvatarUrl)
                                                                    .doOnError(ex -> log.error("Failed to execute getUserDetailsByIds for userIds: {}", distinctIds, ex))
                                                                    .doOnComplete(() -> log.info("Successfully completed getUserDetailsByIds for requested IDs"));
                                                        });
                                            })
                                    ));
        });
    }

    private Flux<UserDetailsDto> filterFoundUsersInOrder(Map<UUID, UserDetailsDto> usersMap, List<UUID> distinctIds) {
        List<UserDetailsDto> foundList = distinctIds.stream()
                .map(usersMap::get)
                .filter(Objects::nonNull)
                .toList();

        return Flux.fromIterable(foundList);
    }

    private Mono<UserDetailsDto> enrichWithAvatarUrl(UserDetailsDto user) {
        return Mono.justOrEmpty(user.avatar())
                .filter(avatar -> avatar.getObjectKey() != null)
                .flatMap(avatar -> avatarObjects.readLink(avatar.getObjectKey(), avatar.getObjectVersion()))
                .doOnNext(url -> user.avatar().setDownloadUrl(url))
                .doOnError(ex -> log.warn(
                        "Failed to generate presigned URL for userId: {}. Cause: {}",
                        user.userId(), ex.getMessage()
                ))
                .thenReturn(user)
                .onErrorResume(ex -> Mono.just(UserDetailsDto.withoutAvatar(user)));
    }

    private Mono<User> verifyUserExists(UUID userId) {
        return userRepository.findById(userId)
                .switchIfEmpty(Mono.error(new DomainException(DomainStatus.NOT_FOUND, "User not found: " + userId)));
    }

    private static UUID parseResponseUuid(String value) {
        if (value == null) {
            throw invalidDirectoryResponse();
        }

        final UUID parsed;
        try {
            parsed = UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            throw invalidDirectoryResponse();
        }

        if (!parsed.toString().equalsIgnoreCase(value)) {
            throw invalidDirectoryResponse();
        }

        return parsed;
    }

    private static DomainException invalidDirectoryResponse() {
        return new DomainException(
                DomainStatus.UNAVAILABLE,
                "Incomplete or invalid directory response"
        );
    }

}
