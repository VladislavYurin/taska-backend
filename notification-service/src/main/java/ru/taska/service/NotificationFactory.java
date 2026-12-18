package ru.taska.service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.taska.domain.Notification;
import ru.taska.event.EventType;
import ru.taska.event.IssueInfo;
import ru.taska.event.TaskaEvent;
import ru.taska.mapper.NotificationMapper;
import tools.jackson.databind.JsonNode;

/**
 * Фабрика уведомлений: по доменному событию строит список сущностей
 * {@link Notification}, которые нужно создать.
 *
 * <p>Класс инкапсулирует правила маршрутизации: какой тип события каким
 * получателям порождает уведомления. Для событий с несколькими получателями
 * (например, задача создана/обновлена/удалена) возвращается несколько
 * уведомлений, при этом дублирующиеся получатели отсекаются.</p>
 *
 * <p>Фабрика не выполняет никаких побочных эффектов: не сохраняет
 * уведомления в БД и не отправляет email. Сохранение и доставка —
 * ответственность {@link NotificationEventHandler}.</p>
 *
 * <p>Если в payload-е события отсутствуют обязательные поля или они
 * некорректны, метод логирует предупреждение и возвращает пустой список,
 * не прерывая обработку события.</p>
 */

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationFactory {

    private final NotificationMapper notificationMapper;

    /**
     * Строит уведомления по доменному событию.
     *
     * <p>Неподдерживаемые типы событий пропускаются с логированием
     * и возвратом пустого списка.</p>
     *
     * @param event   доменное событие.
     * @param eventId идентификатор события (используется как
     *                {@code sourceEventId} уведомлений для трассировки
     *                и дедупликации).
     * @return список уведомлений к созданию; пустой список, если событие
     *         не предполагает уведомлений или payload некорректен.
     */
    public List<Notification> create(TaskaEvent event, UUID eventId) {
        JsonNode payload = event.payload();
        EventType type = EventType.fromValue(event.eventType());

        log.debug("NotificationFactory.create: eventType={}, eventId={}, aggregateId={}",
                type, eventId, event.aggregateId());

        List<Notification> notifications = switch (type) {
            case ISSUE_CREATED -> buildIssueCreated(event, payload, eventId);
            case ISSUE_ASSIGNED -> buildIssueAssigned(event, payload, eventId);
            case ISSUE_TRANSITIONED -> buildIssueTransitioned(event, payload, eventId);
            case ISSUE_UPDATED -> buildIssueUpdated(event, payload, eventId);
            case ISSUE_DELETED -> buildIssueDeleted(event, payload, eventId);
            case ISSUE_LINK_CREATED -> buildIssueLinkCreated(event, payload, eventId);
            case ISSUE_LINK_DELETED -> buildIssueLinkDeleted(event, payload, eventId);
            case USER_INVITED -> buildUserInvited(event, eventId);
            case PROJECT_CREATED -> buildProjectCreated(event, payload, eventId);
            case PROJECT_ARCHIVED -> buildProjectArchived(event, payload);
            case MEMBER_ADDED -> buildMemberAdded(event, payload, eventId);
            case MEMBER_UPDATED -> buildMemberUpdated(event, payload, eventId);
            case MEMBER_REMOVED -> buildMemberRemoved(event, payload, eventId);
            case USER_ACTIVATED -> buildUserActivated(event, eventId);
            case USER_EMAIL_CHANGED, USER_SIGNUP_EXISTING_ACCOUNT -> List.of();
            case PERSONAL_ACCESS_TOKEN_CREATED -> buildPersonalToken(event, payload, true);
            case PERSONAL_ACCESS_TOKEN_REVOKED -> buildPersonalToken(event, payload, false);
            case ISSUE_LABEL_ADDED -> buildLabelAdded(event, payload, eventId);
            case ISSUE_LABEL_REMOVED -> buildLabelRemoved(event, payload, eventId);
            case USER_BLOCKED -> buildUserBlocked(event, payload, eventId);
            case USER_UNBLOCKED -> buildUserUnblocked(event, payload, eventId);
            case ISSUE_COMMENT_CREATED -> buildIssueCommentCreated(event, payload, eventId);
            case ISSUE_ATTACHMENT_ADDED  -> buildAttachmentAdded(event,payload,eventId);
            case ISSUE_ATTACHMENT_DELETED -> buildAttachmentDeleted(event,payload,eventId);
            default -> {
                log.info("Skip unsupported eventType={} eventId={}", event.eventType(), eventId);
                yield List.of();
            }
        };

    log.debug(
        "NotificationFactory.create: created {} notifications for eventType={}, eventId={}",
        notifications.size(),
        type,
        eventId);

        notifications.forEach(n -> n.setTenantId(event.tenantId()));
        return notifications;
    }

    /** Использует сохранённый в outbox снимок для native-событий задач. */
    public List<Notification> createTenant(TaskaEvent event) {
        var payload = event.payload();
        if (!payload.has("recipientIds")) {
            return create(event, event.id());
        }
        var assignee = extractUuid(payload, "assigneeId");
        BiFunction<UUID, IssueInfo, Notification> map = switch (EventType.fromValue(event.eventType())) {
            case ISSUE_ASSIGNED -> assignee == null
                    ? (user, issue) -> notificationMapper.toIssueUnassigned(event, user, issue)
                    : (user, issue) -> notificationMapper.toIssueAssigned(event, user, issue);
            case ISSUE_TRANSITIONED -> (user, issue) -> notificationMapper.toIssueTransitioned(event, user, issue);
            case ISSUE_COMMENT_CREATED -> (user, issue) -> notificationMapper.toCommentCreated(event, user, issue);
            default -> null;
        };
        if (map == null) {
            return create(event, event.id());
        }
        var issue = extractIssueInfo(payload);
        var actor = extractUuid(payload, "actorUserId");
        if (actor == null || skipIfNoIssueInfo(issue, event, event.id())) {
            return List.of();
        }
        var recipients = resolveRecipients(actor, extractUuidList(payload, "recipientIds"), List.of());
        return recipients.stream().map(user -> {
            Notification notification = map.apply(user, issue);
            notification.setTenantId(event.tenantId());
            return notification;
        }).toList();
    }

    private List<Notification> buildPersonalToken(TaskaEvent event, JsonNode payload, boolean created) {
        UUID owner = extractUuid(payload, "userId");
        String prefix = extractString(payload, "tokenPrefix");
        // Only a fixed-length public prefix is allowed into delivery payloads.
        if (owner == null || prefix == null || !prefix.matches("tsk_pat_[A-Za-z0-9_-]{4}")) {
            return List.of();
        }
        return List.of(notificationMapper.toPersonalToken(event, owner, prefix, created));
    }

    private List<Notification> buildProjectArchived(TaskaEvent event, JsonNode payload) {
        UUID projectId = extractUuid(payload, "projectId");
        if (projectId == null) return List.of();
        UUID actor = extractUuid(payload, "actorUserId");
    String name = payload.hasNonNull("projectName") ? payload.get("projectName").asString() : "";
    if (name.isBlank())
      name = payload.hasNonNull("projectKey") ? payload.get("projectKey").asString() : "Project";
        final String displayName = name;
        return resolveRecipients(actor, extractUuidList(payload, "memberIds"), List.of()).stream()
                .map(user -> notificationMapper.toProjectArchived(event, user, projectId, displayName)).toList();
    }

    private List<Notification> buildIssueAssigned(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID assigneeId = extractUuid(payload, "assigneeId");
        UUID actorUserId = extractUuid(payload, "actorUserId");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        // assigneeId == null — исполнитель снят с задачи, уведомляем только watchers
        if (assigneeId == null) {
      log.info("IssueAssigned event without assigneeId (assignee removed), eventId={}", eventId);
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }
        Set<UUID> recipients = resolveRecipients(
                actorUserId,
                assigneeId != null ? List.of(assigneeId) : List.of(),
                watcherIds
        );

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(assigneeId != null
                    ? notificationMapper.toIssueAssigned(event, userId, issueInfo)
                    : notificationMapper.toIssueUnassigned(event, userId, issueInfo));
        }

        return notifications;
    }

    private List<Notification> buildIssueTransitioned(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID actorUserId = extractUuid(payload, "actorUserId");
        UUID assigneeId = extractUuid(payload, "assigneeId");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        if (actorUserId == null && assigneeId == null && watcherIds.isEmpty()) {
            log.warn("IssueTransitioned event without reporterId/assigneeId, eventId={}", eventId);
            return List.of();
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        Set<UUID> recipients = resolveRecipients(
                actorUserId,
                assigneeId != null ? List.of(assigneeId) : List.of(),
                watcherIds
        );

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toIssueTransitioned(event, userId, issueInfo));
        }
        return notifications;
    }

    private List<Notification> buildIssueCreated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID reporterId = extractUuid(payload, "reporterId");
        UUID assigneeId = extractUuid(payload, "assigneeId");

        if (reporterId == null && assigneeId == null) {
            log.warn("IssueCreated event without reporterId/assigneeId, eventId={}", eventId);
            return List.of();
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        List<Notification> notifications = new ArrayList<>();

        if (reporterId != null) {
            notifications.add(notificationMapper.toIssueCreated(event, reporterId, issueInfo));
        }

        if (assigneeId != null && !assigneeId.equals(reporterId) ) {
            notifications.add(notificationMapper.toIssueCreated(event, assigneeId, issueInfo));
        }

        return notifications;
    }

    private List<Notification> buildIssueUpdated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID actorUserId = extractUuid(payload, "actorUserId");
        UUID assigneeId = extractUuid(payload, "assigneeId");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        if (actorUserId == null && assigneeId == null && watcherIds.isEmpty()) {
            log.warn("IssueUpdated event without recipients, eventId={}", eventId);
            return List.of();
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }
        Set<UUID> recipients = resolveRecipients(
                actorUserId,
                assigneeId != null ? List.of(assigneeId) : List.of(),
                watcherIds
        );

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toIssueUpdated(event, userId, issueInfo));
        }
        return notifications;
    }

    private List<Notification> buildIssueDeleted(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID actorUserId = extractUuid(payload, "actorUserId");
        UUID assigneeId = extractUuid(payload, "assigneeId");

        if (actorUserId == null && assigneeId == null) {
            log.warn("IssueDeleted event without recipients, eventId={}", eventId);
            return List.of();
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }
        Set<UUID> recipients = new LinkedHashSet<>();
        if (assigneeId != null && !assigneeId.equals(actorUserId)) {
            recipients.add(assigneeId);
        }

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toIssueDeleted(event, userId, issueInfo));
        }
        return notifications;
    }

    private List<Notification> buildIssueLinkCreated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID createdBy  = extractUuid(payload, "createdBy");
        String targetIssueKey = extractString(payload, "targetIssueKey");
        String linkType = extractString(payload, "linkType");
        UUID linkId = event.aggregateId();
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        Set<UUID> recipients = new LinkedHashSet<>(watcherIds);

        if (createdBy != null) {
            recipients.remove(createdBy);
        }

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toIssueLinkCreated(
                    event, userId, issueInfo, targetIssueKey, linkType, linkId
            ));
        }
        return notifications;
    }

    private List<Notification> buildIssueLinkDeleted(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID deletedBy  = extractUuid(payload, "deletedBy");
        String targetIssueKey = extractString(payload, "targetIssueKey");
        String linkType = extractString(payload, "linkType");
        UUID linkId = event.aggregateId();
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        Set<UUID> recipients = new LinkedHashSet<>(watcherIds);

        if (deletedBy != null) {
            recipients.remove(deletedBy);
        }

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toIssueLinkDeleted(
                    event, userId, issueInfo, targetIssueKey, linkType, linkId
            ));
        }
        return notifications;
    }

    private List<Notification> buildIssueCommentCreated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID actorUserId = extractUuid(payload, "actorUserId");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        if (actorUserId == null) {
            log.warn("CommentCreated event without actorUserId, eventId={}", eventId);
            return List.of();
        }

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        Set<UUID> recipients = new LinkedHashSet<>(watcherIds);
        recipients.remove(actorUserId);

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toCommentCreated(event, userId, issueInfo));
        }
        return notifications;
    }

    private List<Notification> buildUserInvited(TaskaEvent event, UUID eventId) {
        UUID userId = event.aggregateId();
        if (userId == null) {
            log.warn("UserInvited event without aggregateId (user id), eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toUserInvited(event));
    }

    private List<Notification> buildProjectCreated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID createdBy = extractUuid(payload, "createdBy");
        if (createdBy == null) {
            log.warn("ProjectCreated event without createdBy, eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toProjectCreated(event, createdBy));
    }

    private List<Notification> buildMemberAdded(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID userId = extractUuid(payload, "userId");
        if (userId == null) {
            log.warn("MemberAdded event without userId, eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toMemberAdded(event, userId));
    }

    private List<Notification> buildMemberUpdated(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID userId = extractUuid(payload, "userId");
        if (userId == null) {
            log.warn("MemberUpdated event without userId, eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toMemberUpdated(event, userId));
    }

    private List<Notification> buildMemberRemoved(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID userId = extractUuid(payload, "userId");
        if (userId == null) {
            log.warn("MemberRemoved event without userId, eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toMemberRemoved(event, userId));
    }

    private List<Notification> buildUserActivated(TaskaEvent event, UUID eventId) {
        UUID userId = event.aggregateId();
        if (userId == null) {
            log.warn("UserActivated event without aggregateId (user id), eventId={}", eventId);
            return List.of();
        }
        return List.of(notificationMapper.toUserActivated(event));
    }

    private UUID extractUuid(JsonNode payload, String fieldName) {
        if (payload == null || !payload.hasNonNull(fieldName)) {
            return null;
        }
        try {
            return UUID.fromString(payload.get(fieldName).asText());
        } catch (IllegalArgumentException e) {
      log.warn("Invalid UUID in payload field={}", fieldName);
            return null;
        }
    }

    private String extractString(JsonNode payload, String fieldName) {
        if (payload == null || !payload.hasNonNull(fieldName)) {
            return null;
        }
        try {
            return payload.get(fieldName).asText();
        } catch (IllegalArgumentException e) {
      log.warn("Invalid String in payload field={}", fieldName);
            return null;
        }
    }

    /**
     * Извлекает из payload события информацию о задаче.
     */
    private IssueInfo extractIssueInfo(JsonNode payload) {
        UUID issueId = extractUuid(payload, "issueId");
        String issueKey = extractString(payload, "issueKey");
        UUID projectId = extractUuid(payload, "projectId");
        return new IssueInfo(issueId, issueKey, projectId);
    }

    private List<Notification> buildLabelAdded(TaskaEvent event, JsonNode payload, UUID eventId) {

        UUID addedBy = extractUuid(payload, "createdBy");
        String labelName = extractString(payload, "labelName");
        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        if (addedBy == null || labelName == null || issueInfo.issueId() == null) {
            log.warn("LabelAdded event missing required fields, eventId={}", eventId);
            return List.of();
        }

        return List.of(notificationMapper.toLabelAdded(event, addedBy, issueInfo, labelName));
    }

    private List<Notification> buildLabelRemoved(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID removedBy = extractUuid(payload, "deletedBy");
        String labelName = extractString(payload, "labelName");
        IssueInfo issueInfo = extractIssueInfo(payload);
        if (skipIfNoIssueInfo(issueInfo, event, eventId)) {
            return List.of();
        }

        if (removedBy == null || labelName == null || issueInfo.issueId() == null) {
            log.warn("LabelRemoved event missing required fields, eventId={}", eventId);
            return List.of();
        }

        return List.of(notificationMapper.toLabelRemoved(event, removedBy, issueInfo, labelName));
    }

    /**
     * Создает уведомление для пользователя о его блокировке
     */
    private List<Notification> buildUserBlocked(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID userId = extractUuid(payload, "userId");
        String reason = extractString(payload, "reason");

        if (userId == null) {
            log.warn("UserBlocked event without userId, eventId={}", eventId);
            return List.of();
        }

        return List.of(notificationMapper.toUserBlocked(event, userId, reason));
    }

    /**
     * Создает уведомление для пользователя о его разблокировке
     */
    private List<Notification> buildUserUnblocked(TaskaEvent event, JsonNode payload, UUID eventId) {
        UUID userId = extractUuid(payload, "userId");
        String reason = extractString(payload, "reason");

        if (userId == null) {
            log.warn("UserUnblocked event without userId, eventId={}", eventId);
            return List.of();
        }

        return List.of(notificationMapper.toUserUnblocked(event, userId, reason));
    }

    private List<Notification> buildAttachmentAdded (TaskaEvent event, JsonNode payload, UUID eventId){
        UUID actorUserId = extractUuid(payload, "uploadedBy");
        String fileName = extractString(payload, "fileName");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (issueInfo.issueId() == null || fileName == null || actorUserId == null) {
            log.warn("AttachmentAdded event missing required fields, eventId={}", eventId);
            return List.of();
        }

        Set<UUID> recipients = resolveRecipients(actorUserId, List.of(), watcherIds);

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toAttachmentAdded(event, userId, issueInfo, fileName));
        }
        return notifications;
    }
    private List<Notification> buildAttachmentDeleted (TaskaEvent event, JsonNode payload, UUID eventId){
        UUID actorUserId = extractUuid(payload, "deletedBy");
        String fileName = extractString(payload, "fileName");
        List<UUID> watcherIds = extractUuidList(payload, "watcherIds");

        IssueInfo issueInfo = extractIssueInfo(payload);
        if (issueInfo.issueId() == null || fileName == null || actorUserId == null) {
            log.warn("AttachmentDeleted event missing required fields, eventId={}", eventId);
            return List.of();
        }

        Set<UUID> recipients = resolveRecipients(actorUserId, List.of(), watcherIds);

        List<Notification> notifications = new ArrayList<>(recipients.size());
        for (UUID userId : recipients) {
            notifications.add(notificationMapper.toAttachmentDeleted(event, userId, issueInfo, fileName));
        }
        return notifications;
    }

    /**
     * Собирает уникальный набор получателей уведомления из двух источников:
     * <ol>
     *   <li><b>Явные получатели</b> ({@code explicit}) — например, assignee, reporter,
     *       участники, указанные в payload события.</li>
     *   <li><b>Watchers задачи</b> ({@code watcherIds}) — подписчики, полученные из
     *       snapshot в payload.</li>
     * </ol>
     *
     * <p>Правила обработки:</p>
     * <ul>
     *   <li><b>Actor исключается</b> из обоих источников — пользователь,
     *       совершивший действие, не получает уведомление о нём.
     *   </li>
     *   <li><b>Дубликаты не создаются</b> — если один и тот же пользователь
     *       присутствует и в {@code explicit}, и в {@code watcherIds},
     *       он попадёт в результат ровно один раз.
 *       </li>
     *   <li><b>Порядок сохраняется</b> — благодаря {@link LinkedHashSet}
     *       явные получатели идут первыми, затем watchers в порядке их появления.</li>
     * </ul>
     *
     * <p><b>Null-safety:</b> метод безопасно обрабатывает {@code null} в любом из
     * аргументов:</p>
     * <ul>
     *   <li>{@code actorUserId == null} — actor не исключается ни из одного источника;</li>
     *   <li>{@code explicit == null} или содержит {@code null} — такие элементы пропускаются;</li>
     *   <li>{@code watcherIds == null} или содержит {@code null} — такие элементы пропускаются.</li>
     * </ul>
     *
     * @param actorUserId ID пользователя, совершившего действие.
     *                    Исключается из результата. Может быть {@code null}.
     * @param explicit    явные получатели из payload события (например, assignee).
     *                    Может быть {@code null} или пустым.
     * @param watcherIds  ID watchers задачи из snapshot payload.
     *                    Может быть {@code null} или пустым.
     * @return уникальный набор получателей без actor'а и без дубликатов.
     *         Никогда не {@code null} — при отсутствии получателей вернётся пустой {@link Set}.
     */
    private Set<UUID> resolveRecipients(UUID actorUserId, Collection<UUID> explicit, List<UUID> watcherIds) {
        Set<UUID> recipients = new LinkedHashSet<>();
        if (explicit != null) {
            for (UUID id : explicit) {
                if (id != null && !id.equals(actorUserId)){
                    recipients.add(id);
                }
            }
        }
        if (watcherIds != null) {
            for (UUID id : watcherIds) {
                if (id != null && !id.equals(actorUserId)) {
                    recipients.add(id);
                }
            }
        }

        return recipients;
    }

    private List<UUID> extractUuidList(JsonNode payload, String field) {
        if (payload == null || !payload.hasNonNull(field)) return List.of();
        JsonNode array = payload.get(field);
        if (!array.isArray()) return List.of();
        List<UUID> result = new ArrayList<>(array.size());
        for (JsonNode item : array) {
            try {
                result.add(UUID.fromString(item.asString()));
            } catch (IllegalArgumentException e) {
        log.warn("Invalid UUID in list field={}", field);
            }
        }
        return result;
    }

    /**
     * Проверяет, что payload содержит issue-информацию.
     * Если нет — логирует и возвращает true (сигнал «скипнуть создание уведомления»).
     */
    private boolean skipIfNoIssueInfo(IssueInfo issueInfo, TaskaEvent event, UUID eventId) {
        if (!issueInfo.hasAnyField()) {
            log.warn("Event without issue info, skipping. eventType={}, eventId={}, aggregateId={}",
                    event.eventType(), eventId, event.aggregateId());
            return true;
        }
        return false;
    }
}
