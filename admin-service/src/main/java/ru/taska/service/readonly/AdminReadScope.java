package ru.taska.service.readonly;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import reactor.util.context.ContextView;
import ru.taska.domain.DbColumnType;
import ru.taska.dto.ColumnDto;
import ru.taska.dto.ServiceDto;
import ru.taska.dto.TableDto;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.AdminQueryAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** The verified target selects a single namespace before inspecting metadata or building SQL. */
public record AdminReadScope(boolean trusted, UUID tenant, UUID actor) {

    static final AdminReadScope CLASSIC = new AdminReadScope(false, null, null);
    private static final Set<String> OUTBOX = Set.of("id", "tenant_id", "aggregate_type", "aggregate_id",
            "event_type", "status", "created_at", "published_at", "processing_started_at", "attempts", "request_id");
    private static final Map<String, Map<String, Set<String>>> PLATFORM = Map.of(
            "auth", Map.of(
                    "users", Set.of("id", "login", "email", "global_role", "display_name", "status", "created_at", "updated_at"),
                    "credentials", Set.of("id", "user_id", "credential_type", "provider", "failed_attempts",
                            "last_failed_at", "locked_until", "created_at", "updated_at"),
                    "outbox_events", OUTBOX));
    private static final Map<String, Map<String, Set<String>>> TARGET = Map.of(
            "project", Map.of(
                    "projects", Set.of("tenant_id", "id", "project_key", "name", "created_by", "created_at",
                            "updated_at", "archived_at"),
                    "outbox_events", OUTBOX),
            "issue", Map.of(
                    "issues", Set.of("tenant_id", "id", "project_id", "issue_number", "issue_key", "issue_type",
                            "summary", "status_key", "priority", "assignee_id", "reporter_id", "created_at", "updated_at"),
                    "outbox_events", OUTBOX),
            "workflow", Map.of(
                    "workflows", Set.of("tenant_id", "id", "owner_project_id", "name", "created_at", "updated_at"),
                    "statuses", Set.of("tenant_id", "id", "workflow_id", "status_key", "name", "created_at", "updated_at")),
            "notification", Map.of(
                    "notifications", Set.of("tenant_id", "id", "user_id", "notification_type", "created_at", "read_at")));

    public static AdminReadScope from(ContextView view) {
        // The trusted gRPC adapter requires inbound context before entering a business method.
        if (!view.hasKey(VerifiedTenantContext.class)) return CLASSIC;
        var c = RpcContextBridge.details(VerifiedTenantContext.require(view)).getContext();
        if (!AdminQueryAccess.permits(c)) throw denied();
        return new AdminReadScope(true, c.hasTenantId() ? UUID.fromString(c.getTenantId()) : null,
                UUID.fromString(c.getActorUserId()));
    }

    private Map<String, Set<String>> tables(String service) {
        return (tenant == null ? PLATFORM : TARGET).getOrDefault(service, Map.of());
    }

    public boolean allowsService(String service) {
        return !trusted || !tables(service).isEmpty();
    }

    public boolean allows(String service, String table) {
        return !trusted || tables(service).containsKey(table);
    }

    public void requireTable(String service, String table) {
        if (!allows(service, table)) throw denied();
    }

    public ServiceDto catalog(ServiceDto service) {
        if (!trusted) return service;
        var allowed = tables(service.serviceKey());
        var tables = service.tables().stream()
                .filter(t -> allowed.containsKey(t.name()))
                .filter(t -> t.columns().stream().anyMatch(c -> c.primaryKey() && uuid(c, "id")))
                .filter(t -> tenant == null
                        ? t.columns().stream().noneMatch(c -> "tenant_id".equals(c.name()))
                        : t.columns().stream().anyMatch(c -> uuid(c, "tenant_id")))
                .map(t -> new TableDto(t.name(), t.columns().stream()
                        .filter(c -> allowed.get(t.name()).contains(c.name())).toList()))
                .toList();
        return new ServiceDto(service.serviceKey(), service.alias(), tables);
    }

    private boolean uuid(ColumnDto column, String name) {
        return name.equals(column.name()) && DbColumnType.fromPgType(column.type()) == DbColumnType.UUID;
    }

    Map<String, DbColumnType> columns(String service, String table, Map<String, DbColumnType> metadata) {
        if (!trusted) return metadata;
        requireTable(service, table);
        if (metadata.get("id") != DbColumnType.UUID || (tenant == null
                ? metadata.containsKey("tenant_id") : metadata.get("tenant_id") != DbColumnType.UUID)) throw denied();
        Set<String> allowed = tables(service).get(table);
        var result = new LinkedHashMap<String, DbColumnType>();
        metadata.forEach((column, type) -> {
            if (allowed.contains(column)) result.put(column, type);
        });
        return result;
    }

    static DomainException denied() {
        return new DomainException(DomainStatus.PERMISSION_DENIED, "Administrative scope denied",
                Map.of("code", "ADMIN_SCOPE_DENIED"));
    }
}
