package ru.taska.service.readonly;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import ru.taska.dto.FilterOperatorsDto;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

import ru.taska.domain.DbColumnType;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Строит БЕЗОПАСНЫЕ SQL запросы с параметризацией.
 *
 * Принцип работы:
 * 1. Валидирует запрос: существование сервиса, формат имени таблицы,
 *    allowlist/denylist (из конфига), формат колонок фильтров
 * 2. Проверяет, что колонка сортировки — безопасный SQL идентификатор
 * 3. Строит SQL с ПЛЕЙСХОЛДЕРАМИ ($1, $2, ...)
 * 4. Собирает значения для плейсхолдеров в отдельный список
 *
 * Фильтры всегда содержат явный оператор (equals, contains, from, to).
 * Если ни один оператор не задан — колонка не участвует в WHERE.
 *
 * Пример:
 *   Вход: serviceKey="user-service", tableName="users",
 *         filters={status: {equals: "active"}, email: {contains: "john"}}
 *   Выход: PageableListQueries(
 *            selectQuery=SqlQuery("SELECT * FROM users WHERE \"status\" = $1 AND \"email\" ILIKE $2 ESCAPE '\\'", ["active", "%john%"]),
 *            countQuery=SqlQuery("SELECT COUNT(*) FROM users WHERE \"status\" = $1 AND \"email\" ILIKE $2 ESCAPE '\\'", ["active", "%john%"]))
 */

@Slf4j
@Component
@RequiredArgsConstructor
public class ReadOnlyQueryBuilder {

    private final ReadOnlyQueryValidator validator;

    private static final String ORDER_ASC = "ASC";
    private static final String ORDER_DESC = "DESC";


    public PageableListQueries buildSafePageableListQueries(
            String serviceKey,
            String schema,
            String tableName,
            int page,
            int pageSize,
            String sort,
            String order,
            Map<String, FilterOperatorsDto> filters,
            Map<String, DbColumnType> columnTypes,
            String primaryKeyColumn
    ) {
        return buildSafePageableListQueries(serviceKey, schema, tableName, page, pageSize, sort, order,
                filters, columnTypes, primaryKeyColumn, AdminReadScope.CLASSIC);
    }

    PageableListQueries buildSafePageableListQueries(
            String serviceKey, String schema, String tableName, int page, int pageSize, String sort,
            String order, Map<String, FilterOperatorsDto> filters, Map<String, DbColumnType> metadata,
            String primaryKeyColumn, AdminReadScope scope
    ) {
        var columnTypes = scope.columns(serviceKey, tableName, metadata);
        if (scope.trusted() && !"id".equals(primaryKeyColumn)) throw AdminReadScope.denied();
        validator.checkThatStringIsSqlSafe(primaryKeyColumn);

        log.debug("Building query for service='{}', table='{}', page={}, pageSize={}, sort='{}', order='{}'",
                serviceKey, tableName, page, pageSize, sort, order);

        validator.validateServiceAndTable(serviceKey, tableName);

        if (sort != null) {
            validator.validateColumn(sort, columnTypes, "sort");
        }
        for (String filterColumn : filters.keySet()) {
            validator.validateColumn(filterColumn, columnTypes, "filter");
        }
        validator.validateFilterOperatorCompatibility(filters, columnTypes);

        // WHERE и params строим за один проход для гарантии согласованности порядка плейсхолдеров и значений
        ConditionsAndParams conditionsAndParams = buildConditionsAndParams(filters, columnTypes, scope.tenant());
        String whereClause = conditionsAndParams.conditions().isEmpty()
                ? ""
                : " WHERE " + String.join(" AND ", conditionsAndParams.conditions());
        if (deletedProfilesExcluded(serviceKey, tableName))
            whereClause += (whereClause.isEmpty() ? " WHERE " : " AND ") + "account_deleted_at IS NULL";
        List<Object> params = conditionsAndParams.params();

        String qualifiedTable = qualifyTable(schema, tableName);
        String selectSql = buildSelectSql(qualifiedTable, whereClause, page, pageSize, sort, order, primaryKeyColumn,
                scope.trusted() ? projection(columnTypes) : "*");
        String countSql = "SELECT COUNT(*) FROM " + qualifiedTable + whereClause;

        log.debug("Built SELECT query: {}", selectSql);
        log.debug("Built COUNT query: {}", countSql);

        return new PageableListQueries(
                new SqlQuery(selectSql, params),
                new SqlQuery(countSql, params)
        );
    }

    /**
     * Строит безопасный SELECT запрос для получения одной строки по primary key.
     *
     * @param serviceKey    ключ сервиса
     * @param tableName     имя таблицы
     * @param pkColumn      имя PK колонки
     * @param id            значение PK
     * @return SqlQuery с SELECT запросом и параметрами
     */
    public SqlQuery buildSafeGetByIdQuery(
            String serviceKey,
            String schema,
            String tableName,
            String pkColumn,
            String id
    ) {
        log.debug("Building getById query for service='{}', table='{}', pk='{}', id='{}'",
                serviceKey, tableName, pkColumn, id);

        validator.validateServiceAndTable(serviceKey, tableName);
        validator.checkThatStringIsSqlSafe(pkColumn);

        String selectSql = "SELECT * FROM " + qualifyTable(schema, tableName) + " WHERE \"" + pkColumn + "\"::text = $1";

        if (deletedProfilesExcluded(serviceKey, tableName)) selectSql += " AND account_deleted_at IS NULL";
        log.debug("Built getById query: {}", selectSql);

        return new SqlQuery(selectSql, List.of(id));
    }

    SqlQuery buildSafeGetByIdQuery(
            String serviceKey, String schema, String tableName, String pkColumn, String id,
            Map<String, DbColumnType> metadata, AdminReadScope scope
    ) {
        var columns = scope.columns(serviceKey, tableName, metadata);
        if (!scope.trusted() || !"id".equals(pkColumn)) throw AdminReadScope.denied();
        validator.validateServiceAndTable(serviceKey, tableName);
        var key = parseUuidValue(pkColumn, id);
        String select = "SELECT " + projection(columns) + " FROM " + qualifyTable(schema, tableName);
        return scope.tenant() == null
                ? new SqlQuery(select + " WHERE id = $1"
                        + (deletedProfilesExcluded(serviceKey, tableName) ? " AND account_deleted_at IS NULL" : ""), List.of(key))
                : new SqlQuery(select + " WHERE tenant_id = $1 AND id = $2", List.of(scope.tenant(), key));
    }

    private static boolean deletedProfilesExcluded(String service, String table) {
        return ("auth".equals(service) || "auth-service".equals(service)) && "users".equals(table);
    }

    private String projection(Map<String, DbColumnType> columns) {
        return columns.keySet().stream().map(c -> "\"" + c + "\"").collect(Collectors.joining(", "));
    }

    private String buildSelectSql(
            String qualifiedTable,
            String whereClause,
            int page,
            int pageSize,
            String sort,
            String order,
            String primaryKeyColumn,
            String projection
    ) {
        StringBuilder sql = new StringBuilder();
        // 1. SELECT + WHERE
        sql.append("SELECT ").append(projection).append(" FROM ").append(qualifiedTable).append(whereClause);

        // 2. ORDER BY
        if (sort != null && !sort.isEmpty()) {
            sql.append(" ORDER BY \"").append(sort).append("\"");
            sql.append(" ").append(parseOrderDirection(order));
            if (!"*".equals(projection) && !primaryKeyColumn.equals(sort)) {
                sql.append(", \"").append(primaryKeyColumn).append("\" ASC");
            }
        } else {
            // Fallback на primary key: без ORDER BY PostgreSQL не гарантирует порядок строк,
            // что приводит к некорректной пагинации — строки могут дублироваться или теряться между страницами.
            sql.append(" ORDER BY \"").append(primaryKeyColumn).append("\" ASC");
        }

        // 3. LIMIT и OFFSET (пагинация)
        long offset = (long) page * pageSize;
        sql.append(" LIMIT ").append(pageSize).append(" OFFSET ").append(offset);

        return sql.toString();
    }

    /**
     * Парсит направление сортировки.
     * При невалидном значении логирует предупреждение и возвращает ASC по умолчанию.
     */
    private String parseOrderDirection(String order) {
        if (order == null || order.isBlank()) {
            return ORDER_ASC;
        }

        String normalized = order.trim().toUpperCase();

        if (ORDER_ASC.equals(normalized) || ORDER_DESC.equals(normalized)) {
            return normalized;
        }

        throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                "Invalid order direction: '" + order + "'. Allowed values: ASC, DESC");
    }

    /**
     * Строит WHERE-условия с плейсхолдерами и собирает значения параметров за один проход.
     * Гарантирует, что порядок плейсхолдеров ($1, $2, ...) соответствует порядку значений в params.
     *
     * @param filters     фильтры с операторами
     * @param columnTypes типы колонок для определения способа парсинга значений from/to
     * @return условия и параметры
     */
    private ConditionsAndParams buildConditionsAndParams(
            Map<String, FilterOperatorsDto> filters,
            Map<String, DbColumnType> columnTypes,
            UUID tenant
    ) {
        int paramIndex = 1;
        List<String> conditions = new ArrayList<>();
        List<Object> params = new ArrayList<>();
        if (tenant != null) {
            conditions.add("tenant_id = $" + paramIndex++);
            params.add(tenant);
        }

        for (var entry : filters.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList()) {
            String column = entry.getKey();
            FilterOperatorsDto filter = entry.getValue();

            // Экранируем колонку от зарезервированных слов
            String quotedColumn = "\"" + column + "\"";

            if (StringUtils.hasText(filter.equals())) {
                conditions.add(quotedColumn + " = $" + paramIndex++);
                params.add(parseEqualsValue(column, filter.equals(), columnTypes));
            }
            if (StringUtils.hasText(filter.contains())) {
                conditions.add(quotedColumn + " ILIKE $" + paramIndex++ + " ESCAPE '\\'");
                String value = filter.contains()
                        .replace("\\", "\\\\")
                        .replace("%", "\\%")
                        .replace("_", "\\_");
                params.add("%" + value + "%");
            }
            if (StringUtils.hasText(filter.from())) {
                conditions.add(quotedColumn + " >= $" + paramIndex++);
                params.add(parseRangeValue(column, filter.from(), columnTypes));
            }
            if (StringUtils.hasText(filter.to())) {
                conditions.add(quotedColumn + " <= $" + paramIndex++);
                params.add(parseRangeValue(column, filter.to(), columnTypes));
            }
        }

        return new ConditionsAndParams(conditions, params);
    }

    /**
     * Парсит значение для оператора equals в зависимости от типа колонки.
     * Для NUMERIC — BigDecimal, для BOOLEAN — Boolean, для UUID — UUID, остальные — String.
     */
    private Object parseEqualsValue(String column, String value, Map<String, DbColumnType> columnTypes) {
        DbColumnType type = columnTypes.get(column);
        if (type == DbColumnType.UUID) {
            return parseUuidValue(column, value);
        }
        if (type == DbColumnType.NUMERIC) {
            return parseNumericValue(column, value);
        }
        if (type == DbColumnType.BOOLEAN) {
            return parseBooleanValue(column, value);
        }
        return value;
    }

    /**
     * Парсит значение для операторов from/to в зависимости от типа колонки.
     * Для TEMPORAL — OffsetDateTime, для NUMERIC — BigDecimal.
     */
    private Object parseRangeValue(String column, String value, Map<String, DbColumnType> columnTypes) {
        DbColumnType type = columnTypes.get(column);
        if (type == DbColumnType.NUMERIC) {
            return parseNumericValue(column, value);
        }
        if (type==DbColumnType.TEMPORAL) {
            return parseTemporalValue(column, value);
        }
        log.warn("Column of type {} does not support to/from operation", type);
        throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                "Invalid date format for column '" + column
                        + "': expected ISO-8601 (e.g. 2026-01-01T00:00:00Z)");
    }

    private UUID parseUuidValue(String column, String value) {
        try {
            UUID uuid = UUID.fromString(value);
            // UUID.fromString также принимает сокращённые группы вроде 1-1-1-1-1.
            if (!uuid.toString().equalsIgnoreCase(value)) {
                throw new IllegalArgumentException("Non-canonical UUID");
            }
            return uuid;
        } catch (IllegalArgumentException e) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                    "Invalid UUID value for column '" + column + "': expected UUID in 8-4-4-4-12 format");
        }
    }

    private OffsetDateTime parseTemporalValue(String column, String value) {
        try {
            return OffsetDateTime.parse(value);
        } catch (Exception e) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                    "Invalid date format for column '" + column
                            + "': expected ISO-8601 (e.g. 2026-01-01T00:00:00Z)");
        }
    }

    private BigDecimal parseNumericValue(String column, String value) {
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException e) {
            throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                    "Invalid numeric value for column '" + column + "'");
        }
    }

    private String qualifyTable(String schema, String tableName) {
        validator.checkThatStringIsSqlSafe(schema);
        return "\"" + schema + "\".\"" + tableName + "\"";
    }

    private Boolean parseBooleanValue(String column, String value) {
        if ("true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value)) {
            return Boolean.parseBoolean(value);
        }
        throw new DomainException(DomainStatus.INVALID_ARGUMENT,
                "Invalid boolean value for column '" + column
                        + "': expected 'true' or 'false'");
    }
}
