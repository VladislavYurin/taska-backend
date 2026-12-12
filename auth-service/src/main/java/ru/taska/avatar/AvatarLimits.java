package ru.taska.avatar;

import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Отдельные ограничения аватара; общая storage policy вложений здесь не используется. */
@ConfigurationProperties("taska.avatar")
public record AvatarLimits(@DefaultValue("2000000") long maxSizeBytes) {
    public static final long APPROVED_MAX_SIZE_BYTES = 2_000_000;
    public static final List<String> CONTENT_TYPES = List.of("image/jpeg", "image/png", "image/webp");

    public AvatarLimits {
        if (maxSizeBytes < 1 || maxSizeBytes > APPROVED_MAX_SIZE_BYTES) {
            throw new IllegalArgumentException("Лимит аватара должен быть от 1 до 2000000 bytes");
        }
    }

    public void validate(String contentType, long sizeBytes) {
        validateType(contentType);
        validateSize(sizeBytes);
    }

    public void validateType(String contentType) {
        if (contentType == null || !CONTENT_TYPES.contains(contentType)) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Недопустимый тип аватара",
                    Map.of("reason", "AVATAR_CONTENT_TYPE_INVALID"));
        }
    }

    public void validateSize(long sizeBytes) {
        if (sizeBytes < 1 || sizeBytes > maxSizeBytes) {
            throw invalidSize();
        }
    }

    public DomainException invalidSize() {
        return new DomainException(DomainStatus.INVALID_ARGUMENT, "Недопустимый размер аватара",
                Map.of("reason", "AVATAR_SIZE_INVALID", "maxSizeBytes", Long.toString(maxSizeBytes)));
    }
}
