package ru.taska.dto;

import lombok.Builder;
import lombok.Value;
import ru.taska.avatar.AvatarUploadPolicy.Availability;

/**
 * DTO профиля пользователя.
 */
@Value
@Builder
public class UserProfileDto {

    /**
     * Данные об аватаре. {@code null}, если аватар не установлен.
     */
    AvatarDto avatar;
    boolean avatarUnavailable;
    Availability avatarUpload;
    long maxAvatarBytes;
}
