package ru.taska.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.api.AdminApi;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.dto.ListAuditEntriesResponseDto;
import ru.taska.domain.dto.MetadataResponse;
import ru.taska.domain.dto.OutboxServiceTypeDto;
import ru.taska.domain.dto.ProblematicOutboxEventsSummaryResponseDto;
import ru.taska.domain.dto.ReadOnlySingleRowResponseDto;
import ru.taska.domain.dto.ReadOnlyTableRowsResponseDto;
import ru.taska.domain.dto.RetryOutboxEventRequestDto;
import ru.taska.domain.dto.RetryOutboxEventResponseDto;
import ru.taska.domain.dto.SortOrderDto;
import ru.taska.filter.GatewayRequestExecutor;
import ru.taska.transport.grpc.GrpcAdminServiceClient;

import java.time.LocalDate;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

@RestController
@RequiredArgsConstructor
public class AdminReadOnlyController implements AdminApi {

    private static final Set<String> NOT_FILTER_QUERY_PARAMS = Set.of("page", "pageSize", "sort", "order");

    private final GatewayRequestExecutor executor;
    private final GrpcAdminServiceClient adminServiceClient;

    /**
     * GET /api/v1/readonly/outbox/problematic-summary
     * Возвращает сводку проблемных outbox-событий.
     */
    @Override
    public Mono<ResponseEntity<ProblematicOutboxEventsSummaryResponseDto>> getProblematicOutboxEventsSummary(
            String serviceKey,
            String xAdminScope,
            ServerWebExchange exchange) {
        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                adminServiceClient.getProblematicOutboxEventsSummary(serviceKey, context)
                        .map(ResponseEntity::ok)
        );
    }

    /**
     * GET /api/v1/readonly/catalog
     * Возвращает каталог доступных сервисов и таблиц.
     */
    @Override
    public Mono<ResponseEntity<MetadataResponse>> getCatalog(String xAdminScope, ServerWebExchange exchange) {
        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                adminServiceClient.getCatalog(context).map(ResponseEntity::ok)
        );
    }

    /**
     * GET /api/v1/readonly/{service}/{table}
     * Возвращает строки таблицы с пагинацией, сортировкой и фильтрами.
     */
    @Override
    public Mono<ResponseEntity<ReadOnlyTableRowsResponseDto>> listTableRows(
            String service,
            String table,
            Integer page,
            Integer pageSize,
            String sort,
            SortOrderDto order,
            Map<String, String> ignoredFilters,
            String xAdminScope,
            ServerWebExchange exchange) {

        Map<String, String> filters = extractColumnFilters(exchange);

        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                adminServiceClient.listTableRows(service, table, page, pageSize, sort, order, filters, context)
                        .map(ResponseEntity::ok)
        );
    }

    /**
     * GET /api/v1/readonly/{service}/{table}/{id}
     * Возвращает одну строку таблицы по ID.
     */
    @Override
    public Mono<ResponseEntity<ReadOnlySingleRowResponseDto>> getTableRowById(
            String service,
            String table,
            UUID id,
            String xAdminScope,
            ServerWebExchange exchange) {

        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                adminServiceClient.getTableRowById(service, table, id, context)
                        .map(ResponseEntity::ok)
        );
    }

    /**
     * Все query-параметры URL, кроме page/pageSize/sort/order.
     * <p>
     * {@code toSingleValueMap()}: при дублях (?status.equals=a&status.equals=b) берётся одно значение.
     */
    static Map<String, String> extractColumnFilters(ServerWebExchange exchange) {
        Map<String, String> allParams = exchange.getRequest().getQueryParams().toSingleValueMap();
        return allParams.entrySet().stream()
                .filter(entry -> !NOT_FILTER_QUERY_PARAMS.contains(entry.getKey()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /**
     * Выполняет ручной retry outbox-события.
     * <p>
     * Операция доступна только пользователю с глобальной ролью GLOBAL_ADMIN.
     * Actor context формируется из проверенного GatewayContext и не принимается
     * от REST-клиента.
     *
     * @param service  сервис-владелец outbox
     * @param eventId  идентификатор outbox-события
     * @param request  запрос с обязательной причиной retry
     * @param exchange текущий HTTP exchange
     * @return состояние outbox-события после retry
     */
    @Override
    public Mono<ResponseEntity<RetryOutboxEventResponseDto>> retryOutboxEvent(
            OutboxServiceTypeDto service,
            UUID eventId,
            Mono<RetryOutboxEventRequestDto> request,
            String xAdminScope,
            ServerWebExchange exchange
    ) {
        return executor.execute(
                exchange,
                EndpointSecurity.GLOBAL_ADMIN_REQUIRED,
                context -> request
                        .flatMap(body -> adminServiceClient.retryOutboxEvent(
                                service,
                                eventId,
                                body,
                                context
                        ))
                        .map(ResponseEntity::ok)
        );
    }

    /**
     * GET /api/v1/readonly/audit-entries
     * Возвращает страницу журнала аудита с фильтрами (только GLOBAL_ADMIN).
     * <p>
     * {@code actorUserId} и даты валидируются на уровне OpenAPI (uuid / yyyy-MM-dd) и уходят
     * в admin-service строками в ISO-формате.
     */
    @Override
    public Mono<ResponseEntity<ListAuditEntriesResponseDto>> listAuditEntries(
            Integer page,
            Integer pageSize,
            UUID actorUserId,
            String action,
            String targetService,
            String targetTable,
            String targetId,
            String requestId,
            LocalDate createdAtFrom,
            LocalDate createdAtTo,
            String xAdminScope,
            ServerWebExchange exchange) {

        return executor.execute(exchange, EndpointSecurity.GLOBAL_ADMIN_REQUIRED, context ->
                adminServiceClient.listAuditEntries(
                        actorUserId != null ? actorUserId.toString() : null,
                        action,
                        targetService,
                        targetTable,
                        targetId,
                        requestId,
                        createdAtFrom != null ? createdAtFrom.toString() : null,
                        createdAtTo != null ? createdAtTo.toString() : null,
                        page,
                        pageSize,
                        context
                ).map(ResponseEntity::ok)
        );
    }
}
