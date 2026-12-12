package ru.taska.integration;

import static org.assertj.core.api.Assertions.*;

import java.sql.DriverManager;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.util.PSQLException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@Timeout(90)
class PlatformAuditReceiptIntegrationTest {
    @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");

    @BeforeAll
    static void migrate() throws Exception {
        try (var db = DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
             var liquibase = new liquibase.Liquibase("db/changelog/db.changelog-master.yaml",
                     new liquibase.resource.ClassLoaderResourceAccessor(),
                     new liquibase.database.jvm.JdbcConnection(db))) {
            liquibase.update("");
        }
    }

    private static final String INSERT = """
            INSERT INTO taska.admin_audit_log
                (actor_user_id,actor_display_name,actor_roles,action,target_service,target_table,target_id,
                 reason,case_id,permit_id,case_event_key,details_json)
            VALUES (gen_random_uuid(),'Owned','["GLOBAL_ADMIN"]',?,'admin','cases','owned',
                    'TEST',?,?,?,?::jsonb)
            """;

    private String insert(UUID caseId, UUID permit, String key, String action, String details,
                          CyclicBarrier start) throws Exception {
        try (var db = DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
             var stmt = db.prepareStatement(INSERT)) {
            stmt.setString(1, action);
            stmt.setObject(2, caseId);
            stmt.setObject(3, permit);
            stmt.setString(4, key);
            stmt.setString(5, details);
            if (start != null) start.await(15, TimeUnit.SECONDS);
            assertThat(stmt.executeUpdate()).isEqualTo(1);
            return "OK";
        } catch (PSQLException ex) {
            return ex.getSQLState() + "/" + ex.getServerErrorMessage().getConstraint();
        }
    }

    @Test
    void concurrentConsumeIsUniqueByPermitEvenAcrossEventsAndCannotBeRewritten() throws Exception {
        UUID caseId = UUID.randomUUID(), permit = UUID.randomUUID();
        String details = """
                {"caseId":"%s","permitId":"%s","ticketHash":"%s","ticketExpiresAt":"2030-01-01T00:00:00Z",
                 "documentIds":["owned"],"archiveVersion":1,"verifiedRecipientRef":"verified-reference"}
                """.formatted(caseId, permit, "a".repeat(64));
        String consume = "DELIVERY_PERMIT_CONSUMED";
        var start = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> insert(caseId, permit, "one", consume, details, start));
            var b = executor.submit(() -> insert(caseId, permit, "two", consume, details, start));
            assertThat(java.util.List.of(a.get(20, TimeUnit.SECONDS), b.get(20, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder("OK", "23505/admin_audit_permit_consumed_unique");
        }
        assertThat(insert(caseId, permit, "third", consume, details, null))
                .isEqualTo("23505/admin_audit_permit_consumed_unique");
        try (var db = DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
             var stmt = db.createStatement()) {
            String where = " WHERE permit_id='" + permit + "'";
            for (String change : java.util.List.of("UPDATE taska.admin_audit_log SET reason='rewritten'",
                    "UPDATE taska.admin_audit_log SET details_json='{}'", "DELETE FROM taska.admin_audit_log")) {
                assertThatThrownBy(() -> stmt.executeUpdate(change + where)).isInstanceOfSatisfying(
                        PSQLException.class, ex -> {
                            assertThat(ex.getSQLState()).isEqualTo("23514");
                            assertThat(ex.getServerErrorMessage().getConstraint()).isEqualTo("admin_audit_append_only");
                        });
            }
            try (var records = stmt.executeQuery("SELECT reason FROM taska.admin_audit_log" + where)) {
                assertThat(records.next()).isTrue();
                assertThat(records.getString(1)).isEqualTo("TEST");
                assertThat(records.next()).isFalse();
            }
        }
    }

    @Test
    void caseKeysDetailsAndMissingPermitFieldsAreIndependentlyChecked() throws Exception {
        UUID id = UUID.randomUUID();
        assertThat(insert(id, null, "open", "CASE_OPENED", "{}", null)).isEqualTo("OK");
        assertThat(insert(id, null, "open", "CASE_CLOSED", "{}", null))
                .isEqualTo("23505/admin_audit_case_event_unique");
        assertThat(insert(id, null, " ", "CASE_OPENED", "{}", null)).isEqualTo("23514/audit_case_shape");
        assertThat(insert(id, UUID.randomUUID(), "bad", "DELIVERY_PERMIT_CONSUMED", "{}", null))
                .isEqualTo("23514/audit_permit_consumption_required");
        for (String action : java.util.List.of("CASE_OPENED", "RETENTION_DECIDED", "RETRY_OUTBOX_EVENT")) {
            assertThat(insert(id, null, "unexpected", action, "{\"token\":\"forbidden\"}", null))
                    .isEqualTo("23514/audit_details_whitelist");
        }
        assertThat(insert(id, null, "retention", "RETENTION_DECIDED", "{\"result\":\"HOLD\"}", null))
                .isEqualTo("OK");
    }
}
