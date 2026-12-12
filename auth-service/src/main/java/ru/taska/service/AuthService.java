package ru.taska.service;

import reactor.core.publisher.Mono;
import ru.taska.api.common.v1.UserContext;
import ru.taska.dto.AuthResponseDto;
import ru.taska.entity.User;

/**
 * Сервис аутентификации и управления сессиями.
 * <p>Предоставляет методы для входа по email/паролю и обновления токенов по refresh-токену.</p>
 */
public interface AuthService {

    /**
     * Выполняет вход пользователя по email и паролю.
     *
     * @param email    email пользователя
     * @param password пароль в открытом виде
     * @return {@link Mono}, содержащий {@link AuthResponseDto} с токенами
     * @throws ru.taska.exception.DomainException если пользователь не найден, заблокирован, не активирован,
     *                         пароль неверен, превышен лимит попыток и т.д.
     */
    Mono<AuthResponseDto> login(String email, String password);

    /** Private OAuth login: applies existing lock/password policy without creating a JWT/refresh session. */
    Mono<UserContext> authenticateOAuthCredentials(String email, String password);

    /** Проверяет первый фактор и возвращает версию аккаунта, использованную при проверке. */
    Mono<User> authenticateWebCredentials(String email, String password);

    /**
     * Обновляет пару токенов с использованием валидного refresh-токена.
     *
     * @param refreshToken сырой refresh-токен
     * @return {@link Mono}, содержащий новую пару токенов
     * @throws ru.taska.exception.DomainException если refresh-токен недействителен, истёк или пользователь не найден
     */
    Mono<AuthResponseDto> refresh(String refreshToken);

    Mono<Void> setPasswordByToken(String requestId, String token, String newPassword);

    Mono<Void> setPasswordByToken(String requestId, String token, String newPassword, String displayName);
    Mono<ru.taska.dto.InvitationPreview> previewInvitation(String token);

    Mono<UserContext> validateAccessToken(String accessToken);
}
