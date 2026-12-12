package ru.taska.integration;

import static org.assertj.core.api.Assertions.*;
import static ru.taska.security.tenant.AdminReadFixture.query;

import java.sql.DriverManager;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;
import ru.taska.dto.*;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.service.AdminReadonlyService;
import ru.taska.service.MetadataService;
import ru.taska.service.ProblematicOutboxEventService;

@TestPropertySource(properties = {
        "admin.metadata.services.project.schema=it_target",
        "admin.metadata.services.auth.schema=it_platform",
        "admin.outbox.services[0]=project",
        "admin.outbox.services[1]=auth",
        "admin.outbox.max-problematic-list-size=1"
})
class AdminQueryScopeIntegrationTest extends AbstractIT {
    static final UUID A = UUID.randomUUID(), B = UUID.randomUUID();
    static final UUID OTHER_ID = UUID.randomUUID();
    @Autowired AdminReadonlyService read;
    @Autowired ru.taska.repository.ReadOnlyRepository repository;
    @Autowired MetadataService metadata;
    @Autowired ProblematicOutboxEventService outbox;

    @BeforeAll
    static void fixture() throws Exception {
        try (var connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var stmt = connection.createStatement()) {
            stmt.execute("""
                    CREATE SCHEMA it_target;
                    CREATE SCHEMA it_platform;
                    CREATE TABLE it_target.projects (
                        id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant_id uuid NOT NULL, name text, token text);
                    INSERT INTO it_target.projects(tenant_id, name) VALUES ('%1$s','same'), ('%1$s','same');
                    INSERT INTO it_target.projects VALUES ('%3$s','%2$s','foreign','private');
                    CREATE TABLE it_platform.credentials (
                        id uuid PRIMARY KEY DEFAULT gen_random_uuid(), user_id uuid, secret_hash text, meta jsonb);
                    INSERT INTO it_platform.credentials(user_id,secret_hash) VALUES (gen_random_uuid(),'private');
                    CREATE TABLE it_target.outbox_events (
                        id uuid PRIMARY KEY DEFAULT gen_random_uuid(), tenant_id uuid NOT NULL,
                        aggregate_id uuid DEFAULT gen_random_uuid(), aggregate_type text DEFAULT 'project',
                        event_type text DEFAULT 'test', payload jsonb DEFAULT '{"token":"private"}',
                        status text, created_at timestamptz, published_at timestamptz, attempts integer DEFAULT 1,
                        last_error_message text DEFAULT 'private', processing_started_at timestamptz, request_id text);
                    INSERT INTO it_target.outbox_events(tenant_id,status,created_at) VALUES
                        ('%1$s','FAILED',now()), ('%2$s','FAILED',now()-interval '2 days'),
                        ('%2$s','NEW',now()-interval '1 day');
                    """.formatted(A, B, OTHER_ID));
        }
    }

    private ListTableRowsResponseDto list(UUID target, String service, String table, int page, String sort,
                                         Map<String, String> filters) {
        var request = new ListTableRowsRequestDto(service, table, page, 1, sort, "asc", filters);
        return query(target, "listTableRows", read.listTableRows(request, "req", "node")).block();
    }

    private Map<String, Object> project(UUID target, UUID id) {
        var request = new GetTableRowByIdRequestDto("project", "projects", id.toString());
        return query(target, "getTableRowById", read.getTableRowById(request, "req", "node")).block().row();
    }

    @Test
    void eachPooledQuerySeesItsOwnTransactionLocalCompanyAndActor() {
        var requests = reactor.core.publisher.Flux.range(0, 24).flatMap(index -> {
            UUID tenant = index % 2 == 0 ? A : B;
            UUID actor = UUID.randomUUID();
            var row = repository.executeQuery("project", """
                    SELECT current_setting('app.tenant_id', true) AS company,
                           current_setting('app.actor_id', true) AS actor
                    """, java.util.List.of()).single();
            return ru.taska.security.tenant.AdminReadFixture.call(
                    tenant, "listTableRows", false, actor, UUID.randomUUID().toString(), row)
                    .doOnNext(result -> assertThat(result)
                            .containsEntry("company", tenant.toString())
                            .containsEntry("actor", actor.toString()));
        }, 4);
        assertThat(requests.count().block(java.time.Duration.ofSeconds(30))).isEqualTo(24L);
        var leaked = repository.executeQuery("project", """
                SELECT COALESCE(current_setting('app.tenant_id', true), '') AS company,
                       COALESCE(current_setting('app.actor_id', true), '') AS actor
                """, java.util.List.of()).single().block(java.time.Duration.ofSeconds(10));
        assertThat(leaked).containsEntry("company", "").containsEntry("actor", "");
    }

    @Test
    void selectedTenantPrecedesCountFilterPageAndRowId() {
        var one = list(A, "project", "projects", 0, "name", Map.of());
        var two = list(A, "project", "projects", 1, "name", Map.of());
        assertThat(one.total()).isEqualTo(2);
        assertThat(one.columns()).containsExactly("id", "tenant_id", "name");
        UUID id = (UUID) one.maskedRows().getFirst().get("id");
        assertThat(two.maskedRows().getFirst().get("id")).isNotEqualTo(id);
        assertThat(project(A, id)).containsEntry("tenant_id", A).doesNotContainKey("token");
        assertThat(project(B, OTHER_ID)).containsEntry("tenant_id", B);
        assertThatThrownBy(() -> project(A, OTHER_ID))
                .isInstanceOfSatisfying(DomainException.class, e -> assertThat(e.getStatus()).isEqualTo(DomainStatus.NOT_FOUND));
        for (var filters : java.util.List.of(Map.of("tenant_id.equals", B.toString()),
                Map.of("name.equals", "foreign"), Map.of("name.equals", "' OR true --"))) {
            var empty = list(A, "project", "projects", 0, "name", filters);
            assertThat(empty.total()).isZero();
            assertThat(empty.maskedRows()).isEmpty();
        }
    }

    @Test
    void catalogFieldsAndSortAreAllowlistedPerNamespace() {
        var tenant = query(A, "getCatalog", metadata.getCatalog()).block();
        assertThat(tenant.services()).extracting(ServiceDto::serviceKey).contains("project").doesNotContain("auth");
        var platform = query(null, "getCatalog", metadata.getCatalog()).block();
        assertThat(platform.services()).extracting(ServiceDto::serviceKey).containsExactly("auth");
        assertThat(platform.services().getFirst().tables().getFirst().columns())
                .extracting(ColumnDto::name).containsExactly("id", "user_id");
        assertThat(list(null, "auth", "credentials", 0, "id", Map.of()).maskedRows().getFirst())
                .containsOnlyKeys("id", "user_id");
        assertThatThrownBy(() -> list(A, "auth", "credentials", 0, "id", Map.of())).isInstanceOf(DomainException.class);
        assertThatThrownBy(() -> list(null, "project", "projects", 0, "id", Map.of())).isInstanceOf(DomainException.class);
        assertThatThrownBy(() -> list(A, "project", "projects;--", 0, "id", Map.of())).isInstanceOf(DomainException.class);
        assertThatThrownBy(() -> list(A, "project", "projects", 0, "token", Map.of())).isInstanceOf(DomainException.class);
        assertThatThrownBy(() -> list(A, "project", "projects", 0, "id desc", Map.of())).isInstanceOf(DomainException.class);
        assertThatThrownBy(() -> list(null, "auth", "credentials", 0, "id", Map.of("secret_hash.equals", "private")))
                .isInstanceOf(DomainException.class);
    }

    @Test
    void summaryCountsLimitAndFieldsUseOnlyTheSelectedTenant() {
        var request = outbox.getProblematicOutboxEventsSummary("", "req", "node");
        var first = query(A, "getProblematicOutboxEventsSummary", request).block();
        assertThat(first.counts()).hasSize(1);
        assertThat(first.counts().getFirst().failedCount()).isOne();
        assertThat(first.counts().getFirst().overdueNewCount()).isZero();
        assertThat(first.notAllShown()).isFalse();
        assertThat(first.events()).singleElement().satisfies(event -> {
            assertThat(event.payload()).isEqualTo("{}");
            assertThat(event.lastErrorMessage()).isNull();
        });
        var second = query(B, "getProblematicOutboxEventsSummary", request).block();
        assertThat(second.notAllShown()).isTrue();
        assertThat(second.counts().getFirst().overdueNewCount()).isOne();
        assertThatThrownBy(() -> query(A, "getProblematicOutboxEventsSummary",
                outbox.getProblematicOutboxEventsSummary("auth", "req", "node")).block())
                .isInstanceOfSatisfying(DomainException.class,
                        e -> assertThat(e.getStatus()).isEqualTo(DomainStatus.PERMISSION_DENIED));
    }
}
