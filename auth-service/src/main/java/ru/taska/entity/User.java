package ru.taska.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;
import java.util.UUID;
import ru.taska.domain.GlobalRole;

/**
 * Учётная запись пользователя системы.
 *
 * Определяет идентификационные данные пользователя и его статус
 * в жизненном цикле аутентификации.</p>
 *
 * <h3>Идентификаторы пользователя:</h3>
 * <ul>
 *   <li><b>email</b> — адрес электронной почты пользователя.
 *       Используется для входа и уведомлений.</li>
 * </ul>
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@Table(name = "users", schema = "taska")
public class User {

    /**
     * Первичный ключ.
     */
    @Id
    @Column("id")
    private UUID id;

    /**
     * Глобальная роль пользователя.
     */
    @Column("global_role")
    @Builder.Default
    private GlobalRole globalRole = GlobalRole.USER;

    /**
     * Email пользователя.
     */
    @Column("email")
    private String email;

    /**
     * Отображаемое имя пользователя.
     */
    @Column("display_name")
    private String displayName;

    /** Внутренняя версия профиля; не является поколением полномочий или публичным CAS. */
    @Column("profile_version")
    @org.springframework.data.annotation.ReadOnlyProperty
    @Builder.Default
    private long profileVersion = 1;

    /** Credential generation is owned by atomic security transitions, never entity save. */
    @Column("auth_version")
    @org.springframework.data.annotation.ReadOnlyProperty
    @Builder.Default
    private long authVersion = 1;

    /** Classic JWT recovery generation; administrative unblock retains its existing semantics. */
    @Column("password_version")
    @org.springframework.data.annotation.ReadOnlyProperty
    @Builder.Default
    private long passwordVersion = 1;

    @Column("created_via")
    @Builder.Default
    private UserCreatedVia createdVia = UserCreatedVia.INVITATION;

    /**
     * Текущий статус пользователя (INVITED, ACTIVE, BLOCKED, LOCKED).
     */
    @Column("status")
    @Builder.Default
    private UserStatus status = UserStatus.INVITED;

    /** Lifecycle state to restore after an administrative block; never exposed in public DTOs. */
    @Column("blocked_from_status")
    private UserStatus blockedFromStatus;

    /**
     * Временная метка создания записи (аудит).
     */
    @CreatedDate
    @Column("created_at")
    private Instant createdAt;

    /**
     * Временная метка последнего изменения записи (аудит).
     */
    @LastModifiedDate
    @Column("updated_at")
    private Instant updatedAt;

    /**
     * Время, до которого вход в аккаунт заблокирован.
     * Источник правды для {@link UserStatus#LOCKED}.
     */
    @Column("locked_until")
    private Instant lockedUntil;
}
