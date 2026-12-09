package ru.taska.transport.grpc;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import ru.taska.api.auth.profile.v1.ConfirmAdminAvatarUploadRequest;
import ru.taska.api.auth.profile.v1.ConfirmAvatarUploadRequest;
import ru.taska.api.auth.profile.v1.ConfirmAvatarUploadRequestBody;
import ru.taska.api.auth.profile.v1.CreateAdminAvatarUploadUrlRequest;
import ru.taska.api.auth.profile.v1.CreateAvatarUploadUrlRequest;
import ru.taska.api.auth.profile.v1.CreateAvatarUploadUrlRequestBody;
import ru.taska.api.auth.profile.v1.DeleteMyAvatarRequest;
import ru.taska.api.auth.profile.v1.DeleteMyAvatarRequestBody;
import ru.taska.api.auth.profile.v1.GetUserProfileRequest;
import ru.taska.api.auth.profile.v1.GetUserProfileResponse;
import ru.taska.api.auth.profile.v1.GetUserProfileRequestBody;
import ru.taska.api.auth.profile.v1.GetAvatarDownloadUrlRequest;
import ru.taska.api.auth.profile.v1.GetAvatarDownloadUrlRequestBody;
import ru.taska.api.auth.profile.v1.GetUserDetailsByIdsRequest;
import ru.taska.api.auth.profile.v1.GetUserDetailsByIdsRequestBody;
import ru.taska.api.auth.profile.v1.GetUserDetailsByIdsResponse;
import ru.taska.api.auth.profile.v1.ReactorProfileServiceGrpc;
import ru.taska.api.auth.v1.ReactorAuthServiceGrpc;
import ru.taska.api.common.v1.Header;
import ru.taska.config.props.GrpcClientProperties;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.dto.AvatarResponseDto;
import ru.taska.domain.dto.ConfirmAvatarUploadRequestDto;
import ru.taska.domain.dto.CreateAvatarUploadUrlRequestDto;
import ru.taska.domain.dto.CreateAvatarUploadUrlResponseDto;
import ru.taska.domain.dto.GetAvatarDownloadUrlResponseDto;
import ru.taska.mapper.UserProfileMapper;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;


/**
 * Реактивный gRPC-клиент для взаимодействия с микросервисом аутентификации (AuthService).
 * <p>
 * Класс инкапсулирует вызовы удаленных процедур через {@link ReactorAuthServiceGrpc.ReactorAuthServiceStub},
 * управляет динамическими таймаутами (Deadlines) для каждого запроса и координирует маппинг
 * данных между REST DTO и gRPC Protobuf моделями.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GrpcUserProfileServiceClient {

    private final ReactorProfileServiceGrpc.ReactorProfileServiceStub profileServiceStub;
    private final UserProfileMapper profileMapper;
    private final GrpcClientProperties properties;

    public Mono<CreateAvatarUploadUrlResponseDto> createAdminAvatarUploadUrl(
            UUID target, Mono<CreateAvatarUploadUrlRequestDto> request, GatewayContext context) {
        return request.flatMap(body -> {
            requireVerifiedAdminChannel(context);
            return RpcContextBridge.outbound(() -> dynamicStub().createAdminAvatarUploadUrl(
                    CreateAdminAvatarUploadUrlRequest.newBuilder()
                            .setHeader(buildGrpcHeader(context))
                            .setActorUserId(context.userContext().userId())
                            .setTargetAccountId(target.toString())
                            .setContentType(body.getContentType())
                            .setSizeBytes(body.getSizeBytes())
                            .build()));
        }).map(profileMapper::toRestCreateAvatarUploadUrlResponse);
    }

    public Mono<Void> confirmAdminAvatarUpload(
            UUID target, Mono<ConfirmAvatarUploadRequestDto> request, GatewayContext context) {
        return request.flatMap(body -> {
            requireVerifiedAdminChannel(context);
            return RpcContextBridge.outbound(() -> dynamicStub().confirmAdminAvatarUpload(
                    ConfirmAdminAvatarUploadRequest.newBuilder()
                            .setHeader(buildGrpcHeader(context))
                            .setActorUserId(context.userContext().userId())
                            .setTargetAccountId(target.toString())
                            .setObjectKey(body.getObjectKey())
                            .setFileName(body.getFileName())
                            .setContentType(body.getContentType())
                            .build()));
        }).then();
    }

    private static void requireVerifiedAdminChannel(GatewayContext context) {
        if (context.verified() == null) {
            throw new DomainException(DomainStatus.UNAVAILABLE, "Доверенный административный канал недоступен");
        }
    }


    public Mono<String> updateMyProfile(Mono<ru.taska.domain.dto.UpdateDisplayNameRequestDto> request, GatewayContext context) {
        return request.flatMap(body -> ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().updateMyProfile(ru.taska.api.auth.profile.v1.UpdateMyProfileRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context)).setActorUserId(context.userContext().userId())
                        .setDisplayName(ru.taska.util.DisplayNames.normalize(body.getDisplayName())).build())))
                .map(ru.taska.api.auth.profile.v1.UpdateMyProfileResponse::getDisplayName);
    }

    public Mono<AvatarResponseDto> confirmAvatarUpload(
            Mono<ConfirmAvatarUploadRequestDto> request,
            GatewayContext context
    ) {
        log.debug("[{}] Calling confirmAvatarUpload", context.requestId());
        return request
                .flatMap(requestDto->
                        ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().confirmAvatarUpload(
                                ConfirmAvatarUploadRequest.newBuilder()
                                        .setHeader(buildGrpcHeader(context))
                                        .setBody(
                                                ConfirmAvatarUploadRequestBody.newBuilder()
                                                        .setObjectKey(requestDto.getObjectKey())
                                                        .setFileName(requestDto.getFileName())
                                                        .setContentType(requestDto.getContentType())
                                                        .setActorUserId(context.userContext().userId())
                                                        .build()
                                        )
                                        .build()
                        ))
                )
                .map(profileMapper::toRestAvatarResponse);
    }

    public Mono<CreateAvatarUploadUrlResponseDto> createAvatarUploadUrl(
            Mono<CreateAvatarUploadUrlRequestDto> request,
            GatewayContext context
    ) {
        log.debug("[{}] Calling createAvatarUploadUrl", context.requestId());

        return request
                .flatMap(requestDto->
                        ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().createAvatarUploadUrl(
                                CreateAvatarUploadUrlRequest.newBuilder()
                                        .setHeader(buildGrpcHeader(context))
                                        .setBody(
                                                CreateAvatarUploadUrlRequestBody.newBuilder()
                                                        .setContentType(requestDto.getContentType())
                                                        .setSizeBytes(requestDto.getSizeBytes())
                                                        .setActorUserId(context.userContext().userId())
                                                        .build()
                                        )
                                        .build()
                        ))
                )
                .map(profileMapper::toRestCreateAvatarUploadUrlResponse);
    }

    public Mono<Void> deleteMyAvatar(
            GatewayContext context
    ) {
        log.debug("[{}] Calling deleteMyAvatar", context.requestId());

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().deleteMyAvatar(
                DeleteMyAvatarRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                DeleteMyAvatarRequestBody.newBuilder()
                                        .setActorUserId(context.userContext().userId())
                                        .build()
                        )
                        .build()
        ))
        .then();
    }

    public Mono<GetAvatarDownloadUrlResponseDto> getAvatarDownloadUrl(
            UUID userId,
            GatewayContext context
    ) {
        log.debug("[{}] Calling getAvatarDownloadUrl", context.requestId());

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().getAvatarDownloadUrl(
                        GetAvatarDownloadUrlRequest.newBuilder()
                                .setHeader(buildGrpcHeader(context))
                                .setBody(
                                        GetAvatarDownloadUrlRequestBody.newBuilder()
                                                .setUserId(userId.toString())
                                                .build()
                                )
                                .build()
                ))
                .map(profileMapper::toRestGetAvatarDownloadUrlResponse);
    }

    /**
     * Получает данные профилей пользователей по списку идентификаторов одним батч-вызовом.
     *
     * @param userIds идентификаторы пользователей
     * @param context контекст запроса
     * @return ответ auth-service со списком {@link ru.taska.api.auth.profile.v1.UserDetails}
     */
    public Mono<GetUserDetailsByIdsResponse> getUserDetailsByIds(List<UUID> userIds, GatewayContext context) {
        log.debug("[{}] Calling getUserDetailsByIds", context.requestId());

        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().getUserDetailsByIds(
                GetUserDetailsByIdsRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(
                                GetUserDetailsByIdsRequestBody.newBuilder()
                                        .addAllUserIds(userIds.stream().map(UUID::toString).toList())
                                        .build()
                        )
                        .build()
        ));
    }

  public Mono<Boolean> getMyPasswordState(GatewayContext context) {
    return ru.taska.security.tenant.RpcContextBridge.outbound(
            () ->
                ru.taska.api.b2b.v1.ReactorPasswordRecoveryServiceGrpc.newReactorStub(
                        profileServiceStub.getChannel())
                    .withDeadlineAfter(
                        properties.authService().deadlineDuration().toMillis(),
                        TimeUnit.MILLISECONDS)
                    .getMyPasswordState(
                        ru.taska.api.b2b.v1.MyPasswordStateRequest.newBuilder().build()))
        .map(ru.taska.api.b2b.v1.MyPasswordState::getPasswordSet);
  }

    public Mono<GetUserProfileResponse> getUserProfile(GatewayContext context) {
        return ru.taska.security.tenant.RpcContextBridge.outbound(() -> dynamicStub().getUserProfile(GetUserProfileRequest.newBuilder()
                        .setHeader(buildGrpcHeader(context))
                        .setBody(GetUserProfileRequestBody.newBuilder()
                                .setUserId(context.userContext().userId()).build())
                        .build()));
    }

    /**
     * Возвращает gRPC stub с динамически настроенным временем ожидания (deadline).
     */
    private ReactorProfileServiceGrpc.ReactorProfileServiceStub dynamicStub() {
        return profileServiceStub.withDeadlineAfter(
                properties.authService().deadlineDuration().toMillis(),
                TimeUnit.MILLISECONDS
        );
    }

    private Header buildGrpcHeader(GatewayContext context) {
        return ru.taska.mapper.MappingUtils.buildGrpcHeader(context);
    }

}
