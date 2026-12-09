package ru.taska.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.GatewayTokenKind;
import ru.taska.domain.dto.AvatarUploadAvailabilityDto;
import ru.taska.domain.dto.ValidateAccessTokenResponseDto;
import ru.taska.mapper.AuthMapper;
import ru.taska.mapper.UserProfileMapper;
import ru.taska.service.UserService;
import ru.taska.transport.grpc.GrpcUserProfileServiceClient;

@Service
@Slf4j
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {

    private final AuthMapper authMapper;
    private final GrpcUserProfileServiceClient profileClient;
    private final UserProfileMapper profileMapper;

    /**
     * Извлекает информацию о текущем пользователе из уже верифицированного контекста безопасности.
     * <p>
     * Основные поля берутся из проверенного контекста; аватар читается отдельным
     * GetUserProfile только для этой операции. Ошибка обогащения не ломает профиль:
     * avatar остаётся null, а avatarUnavailable=true отличает её от отсутствия фото.
     *
     * @param context текущий контекст окружения запроса на Gateway с заполненным профилем пользователя
     * @return {@link Mono} с REST DTO {@link ValidateAccessTokenResponseDto} для ответа клиенту
     */
    @Override
    public Mono<ValidateAccessTokenResponseDto> getMyInfo(GatewayContext context) {
        log.info("[{}] Resolving getMyInfo from context", context.requestId());
        return Mono.defer(() -> {
            var response = authMapper.toValidateAccessTokenRestResponse(context.userContext());
            response.setAvatarUnavailable(false);
            return Mono.defer(() -> profileClient.getUserProfile(context))
                    .map(profile -> {
                        response.setAvatarUnavailable(profile.getAvatarUnavailable());
                        if (profile.hasAvatar()) response.setAvatar(profileMapper.toAvatarDto(profile.getAvatar()));
                        if (profile.hasAvatarUpload()) {
                            var upload = profile.getAvatarUpload();
                            response.setAvatarUpload(new AvatarUploadAvailabilityDto()
                                    .allowed(context.userContext().tokenKind() == GatewayTokenKind.JWT && upload.getAllowed())
                                    .disabledFlags(upload.getDisabledFlagsList()).maxSizeBytes(upload.getMaxSizeBytes())
                                    .contentTypes(upload.getContentTypesList()).unavailable(upload.getUnavailable()));
                        }
                        return response;
                    })
                    .defaultIfEmpty(response)
                    .onErrorResume(error -> {
                        log.warn("[{}] Could not load current user avatar", context.requestId(), error);
                        response.setAvatar(null);
                        response.setAvatarUnavailable(true);
                        return Mono.just(response);
                    })
              .flatMap(
                  result ->
                      context.verified() == null
                          ? Mono.just(result)
                          : Mono.defer(() -> profileClient.getMyPasswordState(context))
                              .map(
                                  set -> {
                                    result.setPasswordSet(set);
                                    return result;
                                  })
                              .defaultIfEmpty(result)
                              .onErrorReturn(result));
        });
    }
}
