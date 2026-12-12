package ru.taska.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.UserProfileApi;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.dto.AvatarResponseDto;
import ru.taska.domain.dto.ConfirmAvatarUploadRequestDto;
import ru.taska.domain.dto.CreateAvatarUploadUrlRequestDto;
import ru.taska.domain.dto.CreateAvatarUploadUrlResponseDto;
import ru.taska.domain.dto.GetAvatarDownloadUrlResponseDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.transport.grpc.GrpcUserProfileServiceClient;

import java.util.UUID;
import java.util.Map;

@RestController
@RequiredArgsConstructor
public class UserProfileController implements UserProfileApi {

    private static final String AVATAR_CONTRACT_MAX_BYTES = "2000000";
    private final GatewayRequestExecutor executor;
    private final GrpcUserProfileServiceClient grpcClient;
    private final ru.taska.service.UserService userService;

    @Override
    public Mono<ResponseEntity<CreateAvatarUploadUrlResponseDto>> createAdminAvatarUploadUrl(
            UUID userId, Mono<CreateAvatarUploadUrlRequestDto> request, ServerWebExchange exchange) {
        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                grpcClient.createAdminAvatarUploadUrl(userId, request, context)
                        .map(body -> ResponseEntity.ok().cacheControl(CacheControl.noStore().cachePrivate()).body(body)));
    }

    @Override
    public Mono<ResponseEntity<Void>> confirmAdminAvatarUpload(
            UUID userId, Mono<ConfirmAvatarUploadRequestDto> request, ServerWebExchange exchange) {
        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                grpcClient.confirmAdminAvatarUpload(userId, request, context)
                        .thenReturn(ResponseEntity.noContent().build()));
    }

    @Override
    public Mono<ResponseEntity<ru.taska.domain.dto.ValidateAccessTokenResponseDto>> updateMyProfile(
            Mono<ru.taska.domain.dto.UpdateDisplayNameRequestDto> request, ServerWebExchange exchange) {
        return executor.execute(exchange, EndpointSecurity.JWT_SESSION_REQUIRED, context -> request
                .map(body -> {
                    body.setDisplayName(ru.taska.util.DisplayNames.normalize(body.getDisplayName()));
                    return body;
                })
                .flatMap(body -> userService.getMyInfo(context)
                        .flatMap(info -> grpcClient.updateMyProfile(Mono.just(body), context)
                                .map(name -> { info.setDisplayName(name); return info; })))
                .map(ResponseEntity::ok));
    }

    @Override
    public Mono<ResponseEntity<AvatarResponseDto>> confirmAvatarUpload(
            Mono<ConfirmAvatarUploadRequestDto> requestDto,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange, EndpointSecurity.JWT_SESSION_REQUIRED,context ->
                grpcClient.confirmAvatarUpload(requestDto,context)
                        .map(ResponseEntity::ok)
        );
    }

    @Override
    public Mono<ResponseEntity<CreateAvatarUploadUrlResponseDto>> createAvatarUploadUrl(
            Mono<CreateAvatarUploadUrlRequestDto> requestDto,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange,EndpointSecurity.JWT_SESSION_REQUIRED,context->
                grpcClient.createAvatarUploadUrl(requestDto.onErrorMap(WebExchangeBindException.class, error ->
                        error.getFieldError("sizeBytes") == null ? error : new DomainException(
                                DomainStatus.INVALID_ARGUMENT, "Недопустимый размер аватара",
                                Map.of("reason", "AVATAR_SIZE_INVALID", "maxSizeBytes", AVATAR_CONTRACT_MAX_BYTES))), context)
                        .map(ResponseEntity::ok)
        );
    }

    @Override
    public Mono<ResponseEntity<Void>> deleteMyAvatar(
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange,EndpointSecurity.JWT_SESSION_REQUIRED,context ->
                grpcClient.deleteMyAvatar(context)
                        .thenReturn(ResponseEntity.noContent().build())
        );
    }

    @Override
    public Mono<ResponseEntity<GetAvatarDownloadUrlResponseDto>> getAvatarDownloadUrl(
            UUID userId,
            ServerWebExchange exchange
    ) {
        return executor.execute(exchange,EndpointSecurity.PROTECTED,context ->
                grpcClient.getAvatarDownloadUrl(userId,context)
                        .map(ResponseEntity::ok)
        );
    }
}
