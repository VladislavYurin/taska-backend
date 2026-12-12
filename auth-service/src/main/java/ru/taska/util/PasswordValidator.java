package ru.taska.util;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.taska.config.props.PasswordPolicyProperties;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Валидация паролей на пустоту, длину и надежность
 * <p>Работает с codePoints для обеспечиния безопасности non-latin паролей.
 * @see PasswordPolicyProperties
 */

@Component
@RequiredArgsConstructor
@Slf4j
public class PasswordValidator {

    private final PasswordPolicyProperties props;

    /**
     * Валидация переданного пароля
     * @throws ru.taska.exception.DomainException
     */
    public void validate(String password) {
        validate(password, false);
    }

    public void validateForInvitation(String password) {
        validate(password, true);
    }

    private static DomainException invalid(boolean invitation, String reason, String message) {
        return new DomainException(DomainStatus.INVALID_ARGUMENT, message, invitation
                ? Map.of("code", "VALIDATION_FAILED", "field", "password", "reason", reason,
                        "violation", "PASSWORD_REQUIRED".equals(reason) ? "REQUIRED" : "FORMAT")
                : Map.of());
    }

    private void validate(String password, boolean invitation) {
        log.debug("Starting password validation with policy: min={}, max={}, requireUpper={}, requireDigit={}, requireSpecial={}",
                props.min(), props.max(), props.requireUpper(), props.requireDigit(), props.requireSpecial()
                );

        checkBlank(password, invitation);
        checkLength(password, invitation);
        if (password.getBytes(StandardCharsets.UTF_8).length > 72) {
            throw invalid(invitation, "PASSWORD_UTF8_LIMIT", "Password exceeds the BCrypt limit of 72 UTF-8 bytes");
        }
        checkStrength(password, invitation);
    }

    private void checkBlank(String password, boolean invitation) {
        if (password == null || password.isBlank()) {
            log.debug("Password validation failed: null or blank");

            throw invalid(invitation, "PASSWORD_REQUIRED", "Password is required");
        }
    }

    private void checkLength(String password, boolean invitation) {
        int len = password.codePointCount(0, password.length());
        if (len < props.min() || len > props.max()) {

            log.debug("Password validation failed: length={}, min={}, max={}",
                    len, props.min(), props.max()
                    );

            throw invalid(invitation, "PASSWORD_LENGTH",
                    String.format("Password must be at least %d characters and not exceed %d characters",
                            props.min(), props.max()));
        }
    }

    private void checkStrength(String password, boolean invitation) {
        if (props.requireUpper() && !hasUpper(password)) {
            log.debug("Password validation failed: required upper character");

            throw invalid(invitation, "PASSWORD_UPPER_REQUIRED",
                    "Password must have at least 1 upper character");
        }

        if (props.requireDigit() && !hasDigit(password)) {
            log.debug("Password validation failed: required digit character");

            throw invalid(invitation, "PASSWORD_DIGIT_REQUIRED",
                    "Password must have at least 1 digit character");
        }

        if (props.requireSpecial() && !hasSpecial(password)) {
            log.debug("Password validation failed: required special character");

            throw invalid(invitation, "PASSWORD_SPECIAL_REQUIRED",
                    "Password must have at least 1 special character");
        }
    }

    private static boolean hasUpper(String password) {
        return password.codePoints().anyMatch(Character::isUpperCase);
    }

    private static boolean hasDigit(String password) {
        return password.codePoints().anyMatch(Character::isDigit);
    }

    /**
     * Проверяет наличие минимум одного специального символа в пароле
     * <p> Специальным символом считается символ не являющийся буквой, цифрой или пробелом
     */
    private static boolean hasSpecial(String password) {
        return password.codePoints().anyMatch(
                cp -> !Character.isLetterOrDigit(cp)
                        && !Character.isWhitespace(cp)
        );
    }
}
