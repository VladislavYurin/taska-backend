package ru.taska.repository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.config.props.MetadataCatalogProperties;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.service.readonly.AdminReadScope;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

/**
 * Read-only репозиторий для работы с таблицей outbox_events.
 */
@Slf4j
@Repository
@RequiredArgsConstructor
public class ProblematicOutboxEventRepository {

    public static final String COL_FAILED_COUNT = "failed_count";
    public static final String COL_STUCK_COUNT = "stuck_count";
    public static final String COL_OVERDUE_COUNT = "overdue_count";

    private static final String SAFE_PROJECTION = "id, aggregate_type, aggregate_id, event_type, status, "
            + "created_at, published_at, attempts, processing_started_at, request_id, '{}'::jsonb AS payload";
    private final ReadOnlyRepository readOnlyRepository;
    private final MetadataCatalogProperties catalogProperties;

    /**
     * Подсчёт проблемных событий по трём категориям: FAILED, застрявшие PROCESSING, застрявшие NEW.
     */
    public Mono<Map<String, Object>> countProblematicEvents(String serviceKey,
                                                            OffsetDateTime processingCutoff,
                                                            OffsetDateTime newCutoff) {
        return Mono.deferContextual(context -> {
            var scope = AdminReadScope.from(context);
            scope.requireTable(serviceKey, "outbox_events");
            String sql = "SELECT "
                    + "COUNT(*) FILTER (WHERE status = 'FAILED') AS " + COL_FAILED_COUNT + ", "
                    + "COUNT(*) FILTER (WHERE status = 'PROCESSING' AND processing_started_at < $1) AS " + COL_STUCK_COUNT + ", "
                    + "COUNT(*) FILTER (WHERE status = 'NEW' AND created_at < $2) AS " + COL_OVERDUE_COUNT + " "
                    + "FROM " + resolveSchema(serviceKey) + ".outbox_events WHERE "
                    + (scope.tenant() == null ? "" : "tenant_id = $3 AND ")
                    + "status IN ('FAILED', 'PROCESSING', 'NEW')";
            List<Object> params = scope.tenant() == null ? List.of(processingCutoff, newCutoff)
                    : List.of(processingCutoff, newCutoff, scope.tenant());
            return readOnlyRepository.executeQuery(serviceKey, sql, params).singleOrEmpty();
        });
    }

    public Flux<Map<String, Object>> fetchProblematicEvents(String serviceKey,
                                                            OffsetDateTime processingCutoff,
                                                            OffsetDateTime newCutoff,
                                                            int limit) {
        return Flux.deferContextual(context -> {
            var scope = AdminReadScope.from(context);
            scope.requireTable(serviceKey, "outbox_events");
            String sql = "SELECT " + (scope.trusted() ? SAFE_PROJECTION : "*")
                    + " FROM " + resolveSchema(serviceKey) + ".outbox_events WHERE "
                    + (scope.tenant() == null ? "" : "tenant_id = $4 AND ")
                    + "(status = 'FAILED' "
                    + "OR (status = 'PROCESSING' AND processing_started_at < $1) "
                    + "OR (status = 'NEW' AND created_at < $2)) "
                    + "ORDER BY created_at ASC, id ASC LIMIT $3";
            List<Object> params = scope.tenant() == null ? List.of(processingCutoff, newCutoff, limit)
                    : List.of(processingCutoff, newCutoff, limit, scope.tenant());
            return readOnlyRepository.executeQuery(serviceKey, sql, params);
        });
    }

    private String resolveSchema(String serviceKey) {
        MetadataCatalogProperties.ServiceProperties serviceProps = catalogProperties.services().get(serviceKey);
        if (serviceProps == null) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Unknown service: " + serviceKey);
        }
        if (!serviceProps.schema().matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Invalid schema");
        return serviceProps.schema();
    }
}
