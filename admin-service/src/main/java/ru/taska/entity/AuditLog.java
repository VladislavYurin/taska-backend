package ru.taska.entity;

import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

/**
 * Запись журнала аудита административных действий.
 *
 * <p>Фиксирует контекст, инициатора и результат выполнения операций
 * изменения данных для обеспечения прослеживаемости и безопасности.</p>
 */
@Data
@NoArgsConstructor
@Table(name = "admin_audit_log", schema = "taska")
public class AuditLog {
    /**
     * Первичный ключ.
     */
    @Id
    @Column("id")
    private UUID id;

    /**
     * Идентификатор запроса для трассировки цепочки вызовов.
     */
    @Column("request_id")
    private String requestId;

    @Column("tenant_id")
    private UUID tenantId;
    @Column("grant_id")
    private UUID grantId;
    @Column("operation_id")
    private UUID operationId = UUID.randomUUID();
    @Column("actor_auth_version")
    private Long actorAuthVersion = 0L;
    @Column("channel")
    private String channel = "LEGACY";

    /**
     * Идентификатор пользователя, выполнившего действие.
     */
    @Column("actor_user_id")
    private UUID actorUserId;

    /**
     * Отображаемое имя пользователя, выполнившего действие.
     */
    @Column("actor_display_name")
    private String actorDisplayName;

    @Column("actor_email")
    private String actorEmail;

    /**
     * Роли пользователя на момент выполнения действия.
     */
    @Column("actor_roles")
    private JsonNode actorRoles;

    /**
     * Тип административного действия.
     */
    @Column("action")
    private String action;

    /**
     * Сервис, в котором был изменен объект.
     */
    @Column("target_service")
    private String targetService;

    /**
     * Таблица, содержащая измененный объект.
     */
    @Column("target_table")
    private String targetTable;

    /**
     * Идентификатор измененного объекта.
     */
    @Column("target_id")
    private String targetId;

    /**
     * Состояние объекта до изменения.
     */
    @Column("old_value")
    private JsonNode oldValue;

    /**
     * Состояние объекта после изменения.
     */
    @Column("new_value")
    private JsonNode newValue;

    /**
     * Причина выполнения административного действия.
     */
    @Column("reason")
    private String reason;

    /**
     * Временная метка создания записи.
     */
    @CreatedDate
    @Column("created_at")
    private Instant createdAt;
}
