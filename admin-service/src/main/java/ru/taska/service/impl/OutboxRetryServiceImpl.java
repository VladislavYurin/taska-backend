package ru.taska.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.config.props.OutboxRetryProperties;
import ru.taska.domain.OutboxEventSnapshot;
import ru.taska.domain.ScopedRetryResult;
import ru.taska.security.tenant.AdminAuditAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.domain.OutboxStatus;
import ru.taska.domain.OutboxRetryEligibility;
import ru.taska.dto.AuditEventDto;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.OutboxRetryRepository;
import ru.taska.service.AuditService;
import ru.taska.service.OutboxRetryService;
import ru.taska.service.readonly.SensitiveDataMaskService;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Реализация административного retry outbox-событий.
 * <p>
 * Проверяет допустимость состояния outbox-события,
 * переводит событие обратно в NEW, читает состояние после изменения
 * и сохраняет запись аудита.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxRetryServiceImpl implements OutboxRetryService {

    private static final String AUDIT_ACTION = "RETRY_OUTBOX_EVENT";
    private static final String TARGET_TABLE = "outbox_events";
    //для логов
    private static final String AUDIT_RETRY_NODE_ID = "outbox-retry-audit-write";

    private final OutboxRetryRepository outboxRetryRepository;
    private final AuditService auditService;
    private final OutboxRetryProperties properties;
    private final ObjectMapper objectMapper;
    private final SensitiveDataMaskService maskService;

    /**
     * Выполняет ручной retry FAILED или зависшего PROCESSING outbox-события.
     *
     * @param requestId   идентификатор запроса
     * @param nodeId      идентификатор узла
     * @param service     сервис-владелец outbox
     * @param eventId     идентификатор события
     * @param reason      причина ручного retry
     * @param actorUserId идентификатор администратора
     * @param actorDisplayName  имя администратора
     * @param actorRoles  роли администратора
     * @return snapshot события после изменения
     */
    @Override
    public Mono<OutboxEventSnapshot> retryOutboxEvent(
            String requestId,
            String nodeId,
            String service,
            UUID eventId,
            String reason,
            UUID actorUserId,
            String actorDisplayName,
            String actorEmail,
            JsonNode actorRoles
    ) {
        return Mono.deferContextual(context -> {
            if (!context.hasKey(VerifiedTenantContext.class)) {
                return classic(requestId, service, eventId, reason, actorUserId, actorDisplayName, actorEmail, actorRoles);
            }
            var verified = VerifiedTenantContext.require(context);
            var claims = RpcContextBridge.details(verified).getContext();
            if (!AdminAuditAccess.permits(claims, AdminAuditAccess.RETRY, true)
                    || !AdminAuditAccess.retry(claims, service)
                    || !claims.getActorUserId().equals(actorUserId.toString())
                    || !verified.requestId().equals(requestId))
                return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED, "Administrative scope denied",
                        Map.of("code", "ADMIN_SCOPE_DENIED")));
            var attempt = new Attempt(requestId, UUID.randomUUID(), service, eventId, actorUserId, actorDisplayName,
                    actorEmail, Long.parseLong(claims.getActorGeneration()),
                    claims.hasTenantId() ? UUID.fromString(claims.getTenantId()) : null,
                    claims.hasGrantId() ? UUID.fromString(claims.getGrantId()) : null,
                    claims.getCredentialKind().name().substring("CREDENTIAL_KIND_".length()));
            // The owner database and admin_db commit independently. Keep an immutable intent before any write.
            return audit(attempt, "REQUESTED", null)
                    .then(Mono.defer(() -> outboxRetryRepository.retryScoped(service, eventId,
                            attempt.tenant(), actorUserId, Instant.now().minus(properties.stuckThreshold())))
                            .onErrorResume(error -> audit(attempt, "UNKNOWN", null).then(Mono.error(
                                    new DomainException(DomainStatus.INTERNAL, "Retry outcome unavailable")))))
                    .switchIfEmpty(Mono.defer(() -> audit(attempt, "NOT_FOUND", null).then(Mono.error(
                            new DomainException(DomainStatus.NOT_FOUND, "Outbox event not found")))))
                    .flatMap(result -> {
                        if (!result.updated()) return audit(attempt, "REJECTED", result).then(Mono.error(
                                new DomainException(DomainStatus.FAILED_PRECONDITION, "Outbox event not eligible")));
                        return audit(attempt, "SUCCEEDED", result).thenReturn(new OutboxEventSnapshot(eventId,
                                null, null, null, OutboxStatus.NEW, null, result.attempts(), null, null, null, null, null));
                    });
        });
    }

    private record Attempt(String requestId, UUID operation, String service, UUID event, UUID actor, String name,
                           String email, long generation, UUID tenant, UUID grant, String channel) {}

    private Mono<Void> audit(Attempt attempt, String result, ScopedRetryResult state) {
        var next = objectMapper.createObjectNode()
                .put("operationId", attempt.operation().toString()).put("result", result)
                .put("scope", attempt.tenant() == null ? "PLATFORM" : "TENANT");
        if (attempt.tenant() != null) next.put("tenantId", attempt.tenant().toString());
        var entry = AuditEventDto.builder().requestId(attempt.requestId()).operationId(attempt.operation())
                .tenantId(attempt.tenant()).grantId(attempt.grant()).channel(attempt.channel())
                .actorAuthVersion(attempt.generation()).actorUserId(attempt.actor())
                .actorDisplayName(attempt.name()).actorEmail(attempt.email())
                .actorRoles(objectMapper.valueToTree(java.util.List.of("GLOBAL_ADMIN")))
                .action("REQUESTED".equals(result) ? "RETRY_OUTBOX_REQUESTED" : AUDIT_ACTION)
                .targetService(attempt.service()).targetTable(TARGET_TABLE).targetId(attempt.event().toString())
                .reason(result);
        if (state != null) {
            var old = objectMapper.createObjectNode().put("status", state.previous().name())
                    .put("attempts", state.attempts());
            entry.oldValue(old);
            next.put("status", state.updated() ? "NEW" : state.previous().name()).put("attempts", state.attempts());
        }
        return auditService.logAudit(entry.newValue(next).build());
    }

    private Mono<OutboxEventSnapshot> classic(String requestId, String service, UUID eventId, String reason,
                                              UUID actorUserId, String actorDisplayName, String actorEmail,
                                              JsonNode actorRoles) {
        return outboxRetryRepository.findById(service, eventId)
                .switchIfEmpty(Mono.defer(() ->
                        Mono.error(new DomainException(
                                DomainStatus.NOT_FOUND,
                                "Outbox event not found: " + eventId
                        ))
                ))
                .flatMap(oldSnapshot -> {
                    Instant stuckBefore = Instant.now()
                            .minus(properties.stuckThreshold());

                    validateRetryAllowed(oldSnapshot, stuckBefore);

                    return outboxRetryRepository.retry(
                                    service,
                                    eventId,
                                    stuckBefore
                            )
                            .flatMap(rowsUpdated -> {
                                if (rowsUpdated != 1L) {
                                    return Mono.error(new DomainException(
                                            DomainStatus.FAILED_PRECONDITION,
                                            "Outbox event is no longer eligible for retry"
                                    ));
                                }

                                return outboxRetryRepository.findById(
                                                service,
                                                eventId
                                        )
                                        .switchIfEmpty(Mono.defer(() ->
                                                Mono.error(new DomainException(
                                                        DomainStatus.INTERNAL,
                                                        "Outbox event disappeared after retry"
                                                ))
                                        ))
                                        .flatMap(newSnapshot ->
                                                completeRetry(
                                                        requestId,
                                                        service,
                                                        reason,
                                                        actorUserId,
                                                        actorDisplayName,
                                                        actorEmail,
                                                        actorRoles,
                                                        oldSnapshot,
                                                        newSnapshot
                                                )
                                        );
                            });
                });
    }

    /**
     * Завершает retry проверкой неизменности payload, маскированием чувствительных данных
     * и записью административного аудита.
     */
    private Mono<OutboxEventSnapshot> completeRetry(
            String requestId,
            String service,
            String reason,
            UUID actorUserId,
            String actorDisplayName,
            String actorEmail,
            JsonNode actorRoles,
            OutboxEventSnapshot oldSnapshot,
            OutboxEventSnapshot newSnapshot
    ) {
        if (!Objects.equals(
                oldSnapshot.payload(),
                newSnapshot.payload()
        )) {
            return Mono.error(new DomainException(
                    DomainStatus.INTERNAL,
                    "Outbox payload changed during retry"
            ));
        }

        Map<String, Object> maskedPayload = maskService.maskSensitiveDataForAudit(
                Map.of("payload", objectMapper.writeValueAsString(oldSnapshot.payload())),
                service,
                TARGET_TABLE,
                requestId,
                AUDIT_RETRY_NODE_ID
        );
        JsonNode oldValue = toAuditJson(oldSnapshot, maskedPayload.get("payload"));
        JsonNode newValue = toAuditJson(newSnapshot, maskedPayload.get("payload"));

        AuditEventDto auditEvent = AuditEventDto.builder()
                .requestId(requestId)
                .actorUserId(actorUserId)
                .actorDisplayName(actorDisplayName)
                .actorEmail(actorEmail)
                .actorRoles(actorRoles)
                .action(AUDIT_ACTION)
                .targetService(service)
                .targetTable(TARGET_TABLE)
                .targetId(oldSnapshot.id().toString())
                .oldValue(oldValue)
                .newValue(newValue)
                .reason(reason.trim())
                .build();

        return auditService.logAudit(auditEvent)
                .thenReturn(newSnapshot);
    }

    private JsonNode toAuditJson(OutboxEventSnapshot snapshot, Object maskedPayload) {
        ObjectNode node = objectMapper.valueToTree(snapshot);

        if (maskedPayload instanceof String jsonString) {
            node.set("payload", objectMapper.readTree(jsonString));
        } else {
            node.set("payload", objectMapper.valueToTree(maskedPayload));
        }

        return node;
    }

    /**
     * Проверяет, что текущее состояние outbox-события допускает ручной retry.
     * <p>
     * Retry разрешён для события в статусе {@link OutboxStatus#FAILED}
     * или для зависшего события в статусе {@link OutboxStatus#PROCESSING}.
     *
     * @param snapshot    текущее состояние outbox-события
     * @param stuckBefore граница времени, до которой PROCESSING-событие
     *                    считается зависшим
     * @throws DomainException если событие не допускает ручной retry
     */
    private void validateRetryAllowed(
            OutboxEventSnapshot snapshot,
            Instant stuckBefore
    ) {
        if (OutboxRetryEligibility.isRetryable(snapshot.status(), snapshot.processingStartedAt(), stuckBefore)) {
            return;
        }

        throw new DomainException(
                DomainStatus.FAILED_PRECONDITION,
                "Outbox event with status "
                        + snapshot.status()
                        + " is not eligible for retry"
        );
    }
}
