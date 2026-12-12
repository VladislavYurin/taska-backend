package ru.taska.service.readonly;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.config.props.MetadataCatalogProperties;
import ru.taska.domain.DbColumnType;
import ru.taska.domain.PageResult;
import ru.taska.dto.ListTableRowsResponseDto;
import ru.taska.dto.ListTableRowsRequestDto;
import ru.taska.dto.FilterOperatorsDto;
import ru.taska.dto.GetTableRowByIdResponseDto;
import ru.taska.dto.GetTableRowByIdRequestDto;
import ru.taska.dto.AuditEntriesResponseDto;
import ru.taska.dto.FilterAuditDTO;
import ru.taska.entity.AuditLog;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.mapper.AuditLogMapper;
import ru.taska.repository.AuditLogRepository;
import ru.taska.repository.ReadOnlyRepository;
import ru.taska.service.AdminReadonlyService;
import ru.taska.service.MetadataService;
import ru.taska.security.tenant.AdminAuditAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;


@Slf4j
@Service
@RequiredArgsConstructor
public class AdminReadonlyServiceImpl implements AdminReadonlyService {

    /** nodeId в логах маскирования при чтении журнала аудита (исходный nodeId записи не хранится). */
    private static final String AUDIT_READ_NODE_ID = "audit-log-read";

    private final MetadataCatalogProperties catalogProperties;
    private final SensitiveDataMaskService maskService;
    private final MetadataService metadataService;
    private final ReadOnlyRepository readOnlyRepository;
    private final ReadOnlyQueryBuilder queryBuilder;
    private final FilterParser filterParser;
    private final AuditLogRepository auditLogRepository;
    private final AuditLogMapper auditLogMapper;
    private final ObjectMapper objectMapper;

    @Override
    public Mono<ListTableRowsResponseDto> listTableRows(ListTableRowsRequestDto requestDto, String requestId, String nodeId) {
        return Mono.deferContextual(context -> {
            var scope = AdminReadScope.from(context);
            log.debug("listTableRows request: service='{}', table='{}', page={}, pageSize={}, sort='{}', order='{}'",
                    requestDto.serviceKey(), requestDto.tableName(), requestDto.page(),
                    requestDto.pageSize(), requestDto.sort(), requestDto.order());

            String serviceKey = requestDto.serviceKey();
            String tableName = requestDto.tableName();
            scope.requireTable(serviceKey, tableName);
            String schema = resolveSchema(serviceKey);

            int page = normalizePage(requestDto.page());
            int pageSize = normalizePageSize(requestDto.pageSize());
            String sort = requestDto.sort();
            String order = requestDto.order();
            Map<String, FilterOperatorsDto> filters = filterParser.parse(requestDto.filters());

            return Mono.zip(
                    metadataService.getTableColumns(serviceKey, tableName),
                    metadataService.getPrimaryKeyColumn(serviceKey, tableName)
            ).flatMap(tuple -> {
                Map<String, DbColumnType> columnTypes = tuple.getT1();
                String primaryKeyColumn = tuple.getT2();

                PageableListQueries safeQuery = scope.trusted()
                        ? queryBuilder.buildSafePageableListQueries(serviceKey, schema, tableName, page, pageSize,
                                sort, order, filters, columnTypes, primaryKeyColumn, scope)
                        : queryBuilder.buildSafePageableListQueries(serviceKey, schema, tableName, page, pageSize,
                                sort, order, filters, columnTypes, primaryKeyColumn);

                List<String> columnNames = List.copyOf(scope.columns(serviceKey, tableName, columnTypes).keySet());

                return readOnlyRepository.executeQuery(serviceKey, safeQuery.selectQuery().parameterizedQuery(), safeQuery.selectQuery().params())
                        .collectList()
                        .flatMap(rows ->
                                readOnlyRepository.countRows(serviceKey, safeQuery.countQuery().parameterizedQuery(), safeQuery.countQuery().params())
                                        .map(total -> {
                                            List<Map<String, Object>> maskedRows = maskService.maskSensitiveData(
                                                    rows, serviceKey, tableName, requestId, nodeId
                                            );
                                            return new ListTableRowsResponseDto(
                                                    maskedRows, total, page, pageSize,
                                                    columnNames, serviceKey, tableName
                                            );
                                        })
                        );
            });
        });
    }

    @Override
    public Mono<GetTableRowByIdResponseDto> getTableRowById(GetTableRowByIdRequestDto requestDto, String requestId, String nodeId) {
        return Mono.deferContextual(context -> {
            var scope = AdminReadScope.from(context);
            String serviceKey = requestDto.serviceKey();
            String tableName = requestDto.tableName();
            scope.requireTable(serviceKey, tableName);
            String schema = resolveSchema(serviceKey);
            String id = requestDto.id();

            log.debug("getTableRowById request: service='{}', table='{}', id='{}'", serviceKey, tableName, id);

            return metadataService.getPrimaryKeyColumn(serviceKey, tableName)
                    .flatMap(pkColumn -> scope.trusted()
                            ? metadataService.getTableColumns(serviceKey, tableName)
                                    .map(columns -> queryBuilder.buildSafeGetByIdQuery(
                                            serviceKey, schema, tableName, pkColumn, id, columns, scope))
                            : Mono.just(queryBuilder.buildSafeGetByIdQuery(serviceKey, schema, tableName, pkColumn, id)))
                    .flatMap(safeQuery -> {
                        return readOnlyRepository.executeQuery(serviceKey, safeQuery.parameterizedQuery(), safeQuery.params())
                                .next()
                                .switchIfEmpty(Mono.defer(() -> {
                                    return Mono.error(new DomainException(
                                            DomainStatus.NOT_FOUND, "Row not found: " + tableName));
                                }))
                                .map(row -> {
                                    Map<String, Object> maskedRow = maskService.maskSensitiveData(
                                            List.of(row), serviceKey, tableName, requestId, nodeId
                                    ).getFirst();
                                    return new GetTableRowByIdResponseDto(maskedRow);
                                });
                    });
        });
    }

    @Override
    public Mono<PageResult<AuditEntriesResponseDto>> listAuditEntries(FilterAuditDTO filterAuditDTO, Integer page, Integer pageSize) {
        return Mono.deferContextual(context -> {
            boolean trusted = context.hasKey(VerifiedTenantContext.class);
            if (trusted && !AdminAuditAccess.permits(
                    RpcContextBridge.details(VerifiedTenantContext.require(context)).getContext(),
                    AdminAuditAccess.LIST, false)) return Mono.error(AdminReadScope.denied());
            return auditPage(filterAuditDTO, page, pageSize, trusted);
        });
    }

    private Mono<PageResult<AuditEntriesResponseDto>> auditPage(FilterAuditDTO filterAuditDTO, Integer page,
                                                               Integer pageSize, boolean trusted) {
        int resolvedPage = normalizePage(page);
        int resolvedPageSize = normalizePageSize(pageSize);
        long resolvedOffset = (long) resolvedPage * resolvedPageSize;
        FilterAuditDTO safeFilter = filterAuditDTO != null ? filterAuditDTO : FilterAuditDTO.builder().build();

        return Mono.zip(
                        auditLogRepository.findByFilter(safeFilter, resolvedPageSize, resolvedOffset)
                                .collectList(),
                        auditLogRepository.countByFilter(safeFilter)
                )
                .map(tuple -> {
                    List<AuditLog> auditLogs = tuple.getT1();
                    Long count = tuple.getT2();

                    List<AuditEntriesResponseDto> maskedLogs = auditLogs.stream()
                            .map(entry -> trusted ? platformEntry(entry) : maskAndMapAuditLog(entry))
                            .toList();

                    log.debug("Found {} audit entries out of {} total", maskedLogs.size(), count);
                    return new PageResult<>(maskedLogs, count, resolvedPage, resolvedPageSize);
                })
                .doOnError(ex -> log.error("Error fetching audit entries"));
    }

    private AuditEntriesResponseDto platformEntry(AuditLog entry) {
        // Historical rows may contain arbitrary text or provider data. Only return typed retry facts.
        var dto = auditLogMapper.toResponseDto(entry);
        var next = objectMapper.createObjectNode().put("scope", entry.getTenantId() == null ? "PLATFORM" : "TENANT");
        if (entry.getTenantId() != null) next.put("tenantId", entry.getTenantId().toString());
        next.put("operationId", entry.getOperationId().toString());
        String result = "LEGACY";
        JsonNode old = null;
        if (!"LEGACY".equals(entry.getChannel()) && java.util.Set.of("RETRY_OUTBOX_REQUESTED",
                "RETRY_OUTBOX_EVENT").contains(entry.getAction())) {
            if (java.util.Set.of("REQUESTED", "NOT_FOUND", "REJECTED", "UNKNOWN", "SUCCEEDED")
                    .contains(entry.getReason())) result = entry.getReason();
            old = retryFacts(entry.getOldValue());
            next.setAll(retryFacts(entry.getNewValue()));
        }
        next.put("result", result);
        return new AuditEntriesResponseDto(dto.id(), dto.actorUserId(), dto.actorDisplayName(), dto.actorEmail(),
                dto.action(), dto.targetService(), dto.targetTable(), dto.targetId(), old, next, result,
                dto.requestId(), dto.createdAt());
    }

    private tools.jackson.databind.node.ObjectNode retryFacts(JsonNode json) {
        var facts = objectMapper.createObjectNode();
        if (json != null) {
            if (json.path("attempts").isIntegralNumber()) facts.put("attempts", json.path("attempts").asInt());
            var status = json.path("status").asString("");
            if (java.util.Set.of("FAILED", "PROCESSING", "NEW", "PUBLISHED").contains(status)) facts.put("status", status);
        }
        return facts;
    }

    /**
     * Маскирует sensitive-данные в old/new значениях аудит-лога и преобразует в DTO.
     */
    private AuditEntriesResponseDto maskAndMapAuditLog(AuditLog auditLog) {
        Map<String, Object> maskedOldValue = maskService.maskSensitiveDataForAudit(
                convertJsonNodeToMap(auditLog.getOldValue()),
                auditLog.getTargetService(),
                auditLog.getTargetTable(),
                auditLog.getRequestId(),
                AUDIT_READ_NODE_ID
        );
        Map<String, Object> maskedNewValue = maskService.maskSensitiveDataForAudit(
                convertJsonNodeToMap(auditLog.getNewValue()),
                auditLog.getTargetService(),
                auditLog.getTargetTable(),
                auditLog.getRequestId(),
                AUDIT_READ_NODE_ID
        );

        auditLog.setOldValue(convertMapToJsonNode(maskedOldValue));
        auditLog.setNewValue(convertMapToJsonNode(maskedNewValue));

        return auditLogMapper.toResponseDto(auditLog);
    }

    private Map<String, Object> convertJsonNodeToMap(JsonNode jsonNode) {
        if (jsonNode == null || jsonNode.isNull() || jsonNode.isMissingNode()) {
            return null;
        }
        if (!jsonNode.isObject()) {
            log.warn("Expected JSON object but got: {}", jsonNode.getNodeType());
            return null;
        }
        return objectMapper.convertValue(jsonNode, new TypeReference<Map<String, Object>>() {
        });
    }

    private JsonNode convertMapToJsonNode(Map<String, Object> map) {
        if (map == null) {
            return null;
        }
        return objectMapper.valueToTree(map);
    }

    private int normalizePage(Integer page) {
        int defaultPage = catalogProperties.pagination().defaultPage();
        if (page != null && page < 0) {
            log.warn("Invalid page value: {}. Falling back to default: {}", page, defaultPage);
            return defaultPage;
        }
        return (page == null) ? defaultPage : page;
    }

    private int normalizePageSize(Integer pageSize) {
        int defaultPageSize = catalogProperties.pagination().defaultPageSize();
        int maxPageSize = catalogProperties.pagination().maxPageSize();
        if (pageSize != null && pageSize < 1) {
            log.warn("Invalid pageSize value: {}. Falling back to default: {}", pageSize, defaultPageSize);
            return defaultPageSize;
        }
        if (pageSize != null && pageSize > maxPageSize) {
            log.warn("Requested pageSize {} exceeds maximum {}. Clamping to max", pageSize, maxPageSize);
            return maxPageSize;
        }
        return (pageSize == null) ? defaultPageSize : pageSize;
    }

    private String resolveSchema(String serviceKey) {
        MetadataCatalogProperties.ServiceProperties serviceProps = catalogProperties.services().get(serviceKey);
        if (serviceProps == null) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT, "Unknown service: " + serviceKey);
        }
        return serviceProps.schema();
    }
}


