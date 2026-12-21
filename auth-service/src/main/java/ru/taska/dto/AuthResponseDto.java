package ru.taska.dto;

import java.util.UUID;
import lombok.Builder;
import lombok.Value;

/**
 * DTO ответа при аутентификации.
 * <p>Содержит токены доступа и обновления, а также время жизни access-токена в секундах.</p>
 */
@Value
@Builder
public class AuthResponseDto {
    String accessToken;
    String refreshToken;
    Long expiresIn;
    UUID sessionId;
    UUID userId;
    boolean mfaVerified;
    boolean administrative;
}
