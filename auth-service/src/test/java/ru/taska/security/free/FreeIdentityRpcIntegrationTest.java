package ru.taska.security.free;

import static org.junit.jupiter.api.Assertions.*;

import io.r2dbc.spi.*;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.*;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.util.DirectoryInput;

@Testcontainers
@Timeout(90)
class FreeIdentityRpcIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static DatabaseClient db;
  static FreeIdentityRpc rpc;
  static final Duration WAIT = Duration.ofSeconds(10);

  @BeforeAll
  static void start() throws Exception {
    try (var connection =
        java.sql.DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword())) {
      new liquibase.Liquibase(
              "db/changelog/db.changelog-master.yaml",
              new liquibase.resource.ClassLoaderResourceAccessor(),
              new liquibase.database.jvm.JdbcConnection(connection))
          .update("");
    }
    db =
        DatabaseClient.create(
            ConnectionFactories.get(
                ConnectionFactoryOptions.builder()
                    .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                    .option(ConnectionFactoryOptions.HOST, pg.getHost())
                    .option(ConnectionFactoryOptions.PORT, pg.getMappedPort(5432))
                    .option(ConnectionFactoryOptions.DATABASE, pg.getDatabaseName())
                    .option(ConnectionFactoryOptions.USER, pg.getUsername())
                    .option(ConnectionFactoryOptions.PASSWORD, pg.getPassword())
                    .build()));
    rpc =
        new FreeIdentityRpc(
            db,
            new DirectoryInput(
                jakarta.validation.Validation.buildDefaultValidatorFactory().getValidator()));
  }

  @Test
  void exactPurposeScopeIssuerAndNoActorOrTenantAreRequired() {
    var trusted =
        TrustedTenantContext.newBuilder()
            .setServiceIdentity("tenant-service")
            .setIssuerService("tenant-service")
            .setAudienceService("auth-service")
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setServicePurpose("FREE_ELIGIBILITY")
            .setAction("readFreeIdentity")
            .addScopes("free:identity")
            .build();
    assertFalse(FreeIdentityRpc.minimization(trusted));
    var cleanup =
        trusted.toBuilder()
            .setServicePurpose("FREE_MINIMIZATION")
            .clearScopes()
            .addScopes("free:minimize")
            .build();
    assertTrue(FreeIdentityRpc.minimization(cleanup));
    for (var denied :
        java.util.List.of(
            trusted.toBuilder().setServicePurpose("FREE_MINIMIZATION").build(),
            trusted.toBuilder().setActorUserId(UUID.randomUUID().toString()).build(),
            trusted.toBuilder().addScopes("write").build(),
            trusted.toBuilder().setTenantId(UUID.randomUUID().toString()).build(),
            trusted.toBuilder().setIssuerService("api-gateway").build(),
            trusted.toBuilder().setServiceIdentity("auth-service").build(),
            cleanup.toBuilder()
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                .build()))
      assertThrows(DomainException.class, () -> FreeIdentityRpc.minimization(denied));
  }

  @Test
  void adminCanOnlyUseTheDedicatedEnrollmentProof() {
    var actor = UUID.randomUUID();
    db.sql(
            "INSERT INTO taska.users(id,email,display_name,status,global_role)"
                + " VALUES(:u,'ga@example.invalid','Owned','ACTIVE','GLOBAL_ADMIN')")
        .bind("u", actor)
        .then()
        .block(WAIT);
    db.sql("UPDATE taska.users SET free_verified_contact_version=contact_version WHERE id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertThrows(DomainException.class, () -> rpc.load(actor, false).block(WAIT));
    db.sql("UPDATE taska.users SET email_verified_at=now() WHERE id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertEquals("ga@example.invalid", rpc.load(actor, false).block(WAIT).getCanonicalEmail());
  }

  @Test
  void onlyVerifiedCurrentContactsAreVisibleAndCleanupRequiresLiveDeletionFence() {
    var actor = UUID.randomUUID();
    db.sql(
            "INSERT INTO taska.users(id,email,display_name,status,global_role)"
                + " VALUES(:u,'owned@example.invalid','Owned','ACTIVE','USER')")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertThrows(DomainException.class, () -> rpc.load(actor, false).block(WAIT));
    db.sql("UPDATE taska.users SET free_verified_contact_version=contact_version WHERE id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    var proof = rpc.load(actor, false).block(WAIT);
    assertEquals(actor.toString(), proof.getUserId());
    assertEquals("AUTH_EMAIL_V1", proof.getCanonicalizationVersion());
    assertEquals("owned@example.invalid", proof.getCanonicalEmail());
    assertThrows(DomainException.class, () -> rpc.load(actor, true).block(WAIT));
    db.sql("UPDATE taska.users SET email='changed@example.invalid' WHERE id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertThrows(DomainException.class, () -> rpc.load(actor, false).block(WAIT));
    db.sql(
            "UPDATE taska.users SET"
                + " free_verified_contact_version=contact_version,status='BLOCKED',account_deleted_at=now()"
                + " WHERE id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertThrows(DomainException.class, () -> rpc.load(actor, false).block(WAIT));
    assertThrows(DomainException.class, () -> rpc.load(actor, true).block(WAIT));
    db.sql(
            """
            INSERT INTO taska.account_deletion_operations(id,user_id,session_id,challenge_id,state,key_id,
              created_at,updated_at,access_closed_at,proof_expires_at)
            SELECT gen_random_uuid(),id,gen_random_uuid(),gen_random_uuid(),'REMOVING_MEMBERSHIPS','fixture',
              now(),now(),account_deleted_at,now()+interval '10 minutes' FROM taska.users WHERE id=:u
            """)
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertEquals("changed@example.invalid", rpc.load(actor, true).block(WAIT).getCanonicalEmail());
    assertThrows(DomainException.class, () -> rpc.load(actor, false).block(WAIT));
    db.sql("UPDATE taska.account_deletion_operations SET state='ANONYMIZING' WHERE user_id=:u")
        .bind("u", actor)
        .then()
        .block(WAIT);
    assertThrows(DomainException.class, () -> rpc.load(actor, true).block(WAIT));
  }
}
