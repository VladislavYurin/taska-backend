package ru.taska.projectstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static ru.taska.security.tenant.ProjectTestContext.as;
import static ru.taska.security.tenant.ProjectTestContext.cleanup;

import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import io.r2dbc.spi.R2dbcException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Signal;
import ru.taska.ProjectServiceApplication;
import ru.taska.api.b2b.v1.Membership;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import ru.taska.api.b2b.v1.TenantCleanupProof;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.domain.ActionMetadata;
import ru.taska.domain.IssueTypeCreation;
import ru.taska.domain.IssueTypeDeletion;
import ru.taska.domain.Project;
import ru.taska.domain.ProjectIssueType;
import ru.taska.domain.ProjectRole;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.projectbootstrap.TenantStorageConfiguration;
import ru.taska.r2dbc.TenantTransactionExecutor;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@Timeout(90)
class TenantProjectStorageIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static final UUID A=UUID.randomUUID(), B=UUID.randomUUID(), ACTOR=UUID.randomUUID();
  static final Duration WAIT=Duration.ofSeconds(20);
  static final String APP=UUID.randomUUID().toString(), DEPLOY=UUID.randomUUID().toString();
  static final List<String> TABLES=List.of("projects","project_members","project_settings","project_issue_types",
      "project_type_operations","issue_type_creations","issue_type_deletions","outbox_events","project_creation_operations","project_authorization_audit","project_lifecycle_commands",
          "project_deletion_operations",
          "project_resource_identities", "invitation_grant_receipts");
  static DatabaseClient operator, raw;
  static ConnectionPool pool;
  static TenantTransactionExecutor tx;
  static TenantProjectStore store;

  static ConnectionFactory factory(String user,String password) {
    return ConnectionFactories.get(ConnectionFactoryOptions.builder()
        .option(ConnectionFactoryOptions.DRIVER,"postgresql").option(ConnectionFactoryOptions.HOST,pg.getHost())
        .option(ConnectionFactoryOptions.PORT,pg.getMappedPort(5432)).option(ConnectionFactoryOptions.DATABASE,pg.getDatabaseName())
        .option(ConnectionFactoryOptions.USER,user).option(ConnectionFactoryOptions.PASSWORD,password).build());
  }

  @BeforeAll static void setup() throws Exception {
    for (String ext:List.of("sql","psql")) pg.copyFileToContainer(
        MountableFile.forClasspathResource("db/tenant/bootstrap."+ext),"/tmp/bootstrap."+ext);
    var result=pg.execInContainer("psql","-X","-v","ON_ERROR_STOP=1","-U",pg.getUsername(),"-d",pg.getDatabaseName(),
        "-v","service=project","-v","schema=taska","-f","/tmp/bootstrap.psql");
    assertEquals(0,result.getExitCode(),result.getStderr());
    operator=DatabaseClient.create(factory(pg.getUsername(),pg.getPassword()));
    sql("CREATE EXTENSION pgcrypto");
    sql("CREATE SCHEMA project_liquibase AUTHORIZATION taska_project_migrator");
    sql("REVOKE ALL ON SCHEMA project_liquibase FROM PUBLIC");
    sql("ALTER ROLE taska_project_app PASSWORD '"+APP+"'");
    sql("ALTER ROLE taska_project_deployer PASSWORD '"+DEPLOY+"'");
    migrate(); migrate();
    pool=new ConnectionPool(ConnectionPoolConfiguration.builder(factory("taska_project_app",APP))
        .initialSize(1).maxSize(2).maxAcquireTime(WAIT).build());
    raw=DatabaseClient.create(pool); tx=new TenantTransactionExecutor(pool);
    store=new TenantProjectStore(tx,new ObjectMapper());
    new TenantStorageConfiguration().safeProjectRuntime(pool).afterPropertiesSet();
  }

  static void migrate() throws Exception {
    var migration=new TenantStorageConfiguration().projectTenantLiquibase(pg.getJdbcUrl(),"taska_project_deployer",DEPLOY);
    migration.setResourceLoader(new org.springframework.core.io.DefaultResourceLoader());
    migration.afterPropertiesSet();
  }
  static void sql(String text) { operator.sql(text).fetch().rowsUpdated().block(WAIT); }
  @AfterAll static void close() { if(pool!=null)pool.disposeLater().block(WAIT); }
  @BeforeEach void reset() { sql("TRUNCATE taska.resource_operation_receipts"); sql("TRUNCATE "+TABLES.stream().map(t->"taska."+t).collect(java.util.stream.Collectors.joining(","))+" CASCADE"); }

  Project create(UUID tenant,String key) {
    return as(tenant,ACTOR,store.execute(s -> s.insertProject(UUID.randomUUID(),key,"Test",ACTOR)
        .flatMap(p -> s.addMember(p.getId(),ACTOR,ProjectRole.ADMIN,ACTOR)
            .then(s.settings(p.getId(),"{\"retained\":true}",ACTOR))
            .then(s.types().seedDefaults(p.getId())).thenReturn(p)))).block(WAIT);
  }

  @Test void nativeCreationCannotExceedTheRegistryReaderSafetyBound() {
    var own=create(A,"TYPELIMIT");
    operator.sql("INSERT INTO taska.project_issue_types(tenant_id,project_id,code,name,color,shape,sort_order) SELECT :t,:p,'CUSTOM_'||n,'Custom','blue','square',n FROM generate_series(1,4997) n")
        .bind("t",A).bind("p",own.getId()).then().block(WAIT);
    var lifecycle=new TenantProjectTypeLifecycle(lifecycleApi(true,true),store,
        org.mockito.Mockito.mock(ru.taska.capability.TenantDecisionFacts.class),new ru.taska.mapper.ProjectMapperImpl(),new ObjectMapper(),
        org.mockito.Mockito.mock(ru.taska.capability.ManagedDomainReads.class),org.mockito.Mockito.mock(ru.taska.security.tenant.RpcContextSecurity.class));
    var command=ru.taska.api.project.v1.ChangeProjectIssueTypeRequest.newBuilder().setProjectId(own.getId().toString())
        .setActorUserId(ACTOR.toString()).setCode("TOO_MANY").setName("Extra").setColor("blue").build();
    var error=assertThrows(ru.taska.exception.DomainException.class,()->as(A,ACTOR,lifecycle.create(command)).block(WAIT));
    assertEquals("ISSUE_TYPE_REGISTRY_LIMIT",error.getDetails().get("reason"));
    assertEquals(5000L,as(A,ACTOR,store.execute(s->s.types().list(own.getId()).count())).block(WAIT));
    assertEquals(0L,as(A,ACTOR,store.execute(s->s.creations().recoverable().count())).block(WAIT));
    assertNull(as(A,ACTOR,store.execute(s->s.operations().active(own.getId()))).block(WAIT));
  }

  @Test void nativeTypeMetadataAndOrderKeepGenerationAndTenantBoundary() {
    var own=create(A,"TYPES");
    var foreign=create(B,"TYPES");
    var api=lifecycleApi(true,true);
    var types=new TenantProjectTypes(api,store,new ru.taska.mapper.ProjectMapperImpl());
    var before=as(A,ACTOR,store.execute(s->s.types().find(own.getId(),"TASK"))).block(WAIT);
    var request=ru.taska.api.project.v1.ChangeProjectIssueTypeRequest.newBuilder()
        .setProjectId(own.getId().toString()).setActorUserId(ACTOR.toString()).setCode("TASK")
        .setName("Новое имя").setIcon("bug").build();
    var updated=as(A,ACTOR,types.update(request)).block(WAIT);
    assertEquals("Новое имя",updated.getName());
    assertEquals(before.generation().toString(),updated.getGeneration());
    var cleared=as(A,ACTOR,types.update(request.toBuilder().clearIcon().setClearIcon(true).build())).block(WAIT);
    assertFalse(cleared.hasIcon());
    var order=ru.taska.api.project.v1.ReorderProjectIssueTypesRequest.newBuilder()
        .setProjectId(own.getId().toString()).setActorUserId(ACTOR.toString())
        .addAllCodes(List.of("BUG","TASK","STORY")).build();
    assertEquals(List.of("BUG","TASK","STORY"),as(A,ACTOR,types.reorder(order)).block(WAIT)
        .getItemsList().stream().map(ru.taska.api.project.v1.ProjectIssueTypeResponse::getCode).toList());
    assertEquals(before.generation(),as(A,ACTOR,store.execute(s->s.types().find(own.getId(),"TASK"))).block(WAIT).generation());
    assertThrows(Exception.class,()->as(A,ACTOR,types.update(request.toBuilder()
        .setProjectId(foreign.getId().toString()).build())).block(WAIT));
    assertEquals("Task",as(B,ACTOR,store.execute(s->s.types().find(foreign.getId(),"TASK"))).block(WAIT).name());
    assertThrows(Exception.class,()->as(A,ACTOR,types.reorder(order.toBuilder().clearCodes()
        .addAllCodes(List.of("TASK","BUG")).build())).block(WAIT));
    assertEquals(List.of("BUG","TASK","STORY"),as(A,ACTOR,store.execute(s->s.types()
        .list(own.getId()).map(ProjectIssueType::code).collectList())).block(WAIT));
  }

  @Test void nativeTypeFailureAndOperationGateRollBackMetadataSettingsAndAudit() {
    var own=create(A,"TYPEFAIL");
    var types=new TenantProjectTypes(lifecycleApi(true,true),store,new ru.taska.mapper.ProjectMapperImpl());
    var before=as(A,ACTOR,store.execute(s->s.types().find(own.getId(),"TASK"))).block(WAIT);
    var request=ru.taska.api.project.v1.ChangeProjectIssueTypeRequest.newBuilder()
        .setProjectId(own.getId().toString()).setActorUserId(ACTOR.toString()).setCode("TASK").setName("Не сохранено").build();
    sql("ALTER TABLE taska.project_settings ADD CONSTRAINT owned_type_settings_failure CHECK(false) NOT VALID");
    try { assertThrows(Exception.class,()->as(A,ACTOR,types.update(request)).block(WAIT)); }
    finally { sql("ALTER TABLE taska.project_settings DROP CONSTRAINT owned_type_settings_failure"); }
    assertEquals(before,as(A,ACTOR,store.execute(s->s.types().find(own.getId(),"TASK"))).block(WAIT));
    assertEquals(0L,operator.sql("SELECT count(*) AS n FROM taska.project_authorization_audit")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    as(A,ACTOR,store.execute(s->s.lock(own.getId())
        .then(s.operations().reserve(own.getId(),UUID.randomUUID(),"CREATE_TYPE")))).block(WAIT);
    assertThrows(Exception.class,()->as(A,ACTOR,types.update(request)).block(WAIT));
    assertEquals(before,as(A,ACTOR,store.execute(s->s.types().find(own.getId(),"TASK"))).block(WAIT));
    assertEquals(0L,operator.sql("SELECT count(*) AS n FROM taska.project_authorization_audit")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
  }

  @Test void sameKeyIsIndependentAndConcurrentDuplicateRollsBack() {
    var a=create(A,"SAME"); var b=create(B,"SAME");
    assertNotEquals(a.getId(),b.getId());
    assertThrows(Exception.class,()->create(A,"SAME"));
    var attempts=Flux.merge(
        as(A,ACTOR,store.execute(s->s.insertProject(UUID.randomUUID(),"RACE","one",ACTOR))).materialize(),
        as(A,ACTOR,store.execute(s->s.insertProject(UUID.randomUUID(),"RACE","two",ACTOR))).materialize())
        .filter(signal->!signal.isOnComplete()).collectList().block(WAIT);
    assertEquals(1,attempts.stream().filter(Signal::isOnNext).count());
    assertEquals(1,attempts.stream().filter(Signal::isOnError).count());
    assertEquals(2L,as(A,ACTOR,store.execute(s->s.countProjects())).block(WAIT));
    assertEquals(1L,as(B,ACTOR,store.execute(s->s.countProjects())).block(WAIT));
  }

  @Test void crossTenantReadsBatchSettingsMembersAndWritesAreIsolated() {
    var a=create(A,"A");var b=create(B,"B");
    as(A,ACTOR,store.execute(s->s.find(b.getId()).doOnNext(p->fail("foreign project"))
        .then(s.infoBatch(List.of(a.getId(),b.getId())).collectList())
        .doOnNext(rows->assertEquals(List.of(a.getId()),rows.stream().map(x->x.id()).toList()))
        .then(s.settings(b.getId())).doOnNext(x->fail("foreign settings"))
        .then(s.members(b.getId()).count()).doOnNext(n->assertEquals(0L,n))
        .then(s.changeRole(b.getId(),ACTOR,ProjectRole.VIEWER)).doOnNext(n->assertEquals(0L,n))
        .then(s.removeMember(b.getId(),ACTOR)).doOnNext(n->assertEquals(0L,n)))).block(WAIT);
    assertThrows(Exception.class,()->as(A,ACTOR,store.execute(s->s.update(b.toBuilder().name("stolen").build()))).block(WAIT));
    assertEquals("Test",as(B,ACTOR,store.execute(s->s.find(b.getId()))).block(WAIT).getName());
    assertEquals(ProjectRole.ADMIN,as(B,ACTOR,store.execute(s->s.members(b.getId()).single())).block(WAIT).getRole());
    assertTrue(as(B,ACTOR,store.execute(s->s.settings(b.getId()))).block(WAIT).contains("true"));
  }

  @Test void realAppRoleRejectsForeignFkTenantMutationAndMissingTenant() {
    var a=create(A,"A"); var b=create(B,"B");
    for(var project:List.of(b.getId(),UUID.randomUUID())) {
      assertEquals(DomainStatus.NOT_FOUND,assertThrows(DomainException.class,()->as(A,ACTOR,store.execute(s->s.settings(project,"{}",ACTOR))).block(WAIT)).getStatus());
      assertEquals(DomainStatus.NOT_FOUND,assertThrows(DomainException.class,()->as(A,ACTOR,store.execute(s->s.addMember(project,UUID.randomUUID(),ProjectRole.MEMBER,ACTOR))).block(WAIT)).getStatus());
      // Also bypass repository prechecks to prove real PostgreSQL FK rejection as the app LOGIN.
      for(String statement:List.of(
              "INSERT INTO taska.project_settings(tenant_id,project_id,updated_by)"
                  + " VALUES(:t,:p,:actor)",
              "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by)"
                  + " VALUES(:t,:p,:actor,'MEMBER',:actor)")) {
        var rejected=assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql(statement)
            .bind("t",A).bind("p",project).bind("actor",ACTOR).then())).block(WAIT));
        assertEquals("23503",sqlState(rejected));
      }
    }
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql("UPDATE taska.projects SET tenant_id=:b WHERE id=:id")
        .bind("b",B).bind("id",a.getId()).then())).block(WAIT));
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql(
                                    "INSERT INTO taska.projects(project_key,name,created_by)"
                                        + " VALUES('MISSING','x',:actor)")
        .bind("actor",ACTOR).then())).block(WAIT));
    assertEquals(0L,raw.sql("SELECT count(*) n FROM taska.projects").map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    assertThrows(Exception.class,()->store.execute(s->s.countProjects()).block(WAIT));
    assertThrows(Exception.class,()->raw.sql(
                    "INSERT INTO taska.projects(tenant_id,project_key,name,created_by)"
                        + " VALUES(:t,'NO_CONTEXT','x',:a)")
        .bind("t",A).bind("a",ACTOR).then().block(WAIT));
    assertEquals(a.getId(),as(A,ACTOR,store.execute(s->s.findByKey("A"))).block(WAIT).getId());
  }

  @Test void nativeDispatcherCannotReadEventsAndJobCanOnlyAckTheLeasedCompany() {
    var password=UUID.randomUUID().toString();
    sql("ALTER ROLE taska_project_job PASSWORD '"+password+"'");
    sql("ALTER ROLE taska_project_dispatcher PASSWORD '"+password+"'");
    sql("TRUNCATE taska.tenant_work_signals,taska.tenant_work_partitions");
    var job=DatabaseClient.create(factory("taska_project_job",password));
    var dispatcher=DatabaseClient.create(factory("taska_project_dispatcher",password));
    for(var tenant:List.of(A,B)) {
      var project=create(tenant,"WORK");
      as(tenant,ACTOR,store.execute(s->s.archive(project.getId()))).block(WAIT);
    }
    assertThrows(Exception.class,()->dispatcher.sql("SELECT * FROM taska.outbox_events").fetch().all().collectList().block(WAIT));
    assertEquals(2L,dispatcher.sql("SELECT count(*) n FROM taska.tenant_work_partitions")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    assertEquals(0L,job.sql("SELECT count(*) n FROM taska.outbox_events")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    var scoped=new TenantTransactionExecutor(job.getConnectionFactory());
    assertThrows(Exception.class,()->as(A,ACTOR,scoped.execute(db->db.sql(
        "UPDATE taska.outbox_events SET status='PUBLISHED'").then())).block(WAIT));
    var events=new java.util.ArrayList<UUID>();
    var worker=new ru.taska.jobs.TenantOutboxWorker<UUID>(job,(r,m)->r.get("tenant_id",UUID.class),
        tenant->Mono.fromRunnable(()->events.add(tenant)),false);
    assertEquals(1,worker.run(1).block(WAIT));
    assertEquals(1,worker.run(1).block(WAIT));
    assertEquals(List.of(A,B),events);
    assertEquals(0,worker.run(2).block(WAIT));
    assertEquals(2L,operator.sql("SELECT count(*) n FROM taska.outbox_events WHERE status='PUBLISHED'")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
  }

  @Test void archiveKeepsUuidQuotaAndOtherTenantAndEmitsOneEvent() {
    var a=create(A,"SAME");var b=create(B,"SAME");
    var results=Flux.merge(as(A,ACTOR,store.execute(s->s.archive(a.getId()))),as(A,ACTOR,store.execute(s->s.archive(a.getId()))))
        .collectList().block(WAIT);
    assertEquals(results.get(0).getArchivedAt(),results.get(1).getArchivedAt());
    assertEquals(a.getId(),results.get(0).getId());
    assertEquals(1L,as(A,ACTOR,store.execute(s->s.countProjects())).block(WAIT));
    assertEquals(0L,as(A,ACTOR,store.execute(s->s.listForUser(ACTOR).count())).block(WAIT));
    assertEquals(1L,as(A,ACTOR,store.execute(s->s.eventIds(a.getId()).count())).block(WAIT));
    assertNull(as(B,ACTOR,store.execute(s->s.find(b.getId()))).block(WAIT).getArchivedAt());
    assertEquals(1L,as(B,ACTOR,store.execute(s->s.listForUser(ACTOR).count())).block(WAIT));
    assertThrows(Exception.class,()->as(B,ACTOR,store.execute(s->s.archive(a.getId()))).block(WAIT));
  }

  @Test void memberCannotArchiveAndFailureRollsBackArchiveOutbox() {
    var p=create(A,"A");var viewer=UUID.randomUUID();
    as(A,ACTOR,store.execute(s->s.addMember(p.getId(),viewer,ProjectRole.VIEWER,ACTOR))).block(WAIT);
    assertThrows(Exception.class,()->as(A,viewer,store.execute(s->s.archive(p.getId()))).block(WAIT));
    assertThrows(Exception.class,()->as(A,ACTOR,store.execute(s->s.archive(p.getId())
        .then(Mono.error(new IllegalStateException("injected rollback"))))).block(WAIT));
    assertNull(as(A,ACTOR,store.execute(s->s.find(p.getId()))).block(WAIT).getArchivedAt());
    assertEquals(0L,as(A,ACTOR,store.execute(s->s.eventIds(p.getId()).count())).block(WAIT));
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql("DELETE FROM taska.projects WHERE tenant_id=:t AND id=:id")
        .bind("t",A).bind("id",p.getId()).then())).block(WAIT));
  }

  @Test void unitOfWorkRollsBackAllRowsAndPoolDoesNotLeakTenant() {
    UUID id=UUID.randomUUID();
    assertThrows(Exception.class,()->as(A,ACTOR,store.execute(s->s.insertProject(id,"ROLLBACK","x",ACTOR)
        .then(s.addMember(id,ACTOR,ProjectRole.ADMIN,ACTOR)).then(s.types().seedDefaults(id))
        .then(s.appendEvent(id,"test","{}"))
        .then(s.settings(UUID.randomUUID(),"{}",ACTOR)))).block(WAIT));
    for(UUID tenant:List.of(A,B)) assertEquals(0L,as(tenant,ACTOR,store.execute(s->s.countProjects())).block(WAIT));
    for(String table:TABLES) assertEquals(0L,operator.sql("SELECT count(*) n FROM taska."+table).map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    var escaped=as(A,ACTOR,store.execute(Mono::just)).block(WAIT);
    assertThrows(Exception.class,()->as(A,ACTOR,escaped.countProjects()).block(WAIT));
  }

  @Test void registryBatchReorderAndSettingsUseSameScope() {
    var a=create(A,"A");var b=create(B,"B");
    as(A,ACTOR,store.execute(s->s.types().reorder(a.getId(),List.of("BUG","STORY","TASK"))
        .then(s.types().syncLegacySettings(a.getId(),ACTOR))
        .then(s.types().listBatch(List.of(a.getId(),b.getId())).collectList())
        .doOnNext(rows->{assertEquals(3,rows.size());assertEquals("BUG",rows.get(0).code());})
        .then(s.types().list(b.getId()).count()).doOnNext(n->assertEquals(0L,n)))).block(WAIT);
    assertEquals("TASK",as(B,ACTOR,store.execute(s->s.types().list(b.getId()).next())).block(WAIT).code());
    assertThrows(Exception.class,()->as(A,ACTOR,store.execute(s->s.types().seedDefaults(b.getId()))).block(WAIT));
  }

  @Test void rolesAndPoliciesHaveNoPrivilegeBypass() {
    assertThrows(Exception.class,()->new TenantStorageConfiguration().safeProjectRuntime(factory(pg.getUsername(),pg.getPassword())).afterPropertiesSet());
    for(String statement:List.of("SET ROLE taska_project_migrator","TRUNCATE taska.projects","ALTER TABLE taska.projects DISABLE ROW LEVEL SECURITY",
        "CREATE TABLE taska.unsafe(id int)","UPDATE taska.outbox_events SET status='PUBLISHED'",
        "UPDATE taska.invitation_grant_receipts SET outcome='PROJECT_REMOVED'",
        "DELETE FROM taska.invitation_grant_receipts"))
      assertThrows(Exception.class,()->raw.sql(statement).then().block(WAIT));
    assertEquals((long) TABLES.size()+3,operator.sql(
                "SELECT count(*) n FROM pg_class WHERE relnamespace='taska'::regnamespace AND"
                    + " relrowsecurity AND relforcerowsecurity")
        .map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    for(String table:TABLES) assertEquals(0L,raw.sql("SELECT count(*) n FROM taska."+table).map((r,m)->r.get("n",Long.class)).one().block(WAIT));
  }

  @Test void journalCommandsDenyMissingOrDifferentHumanActorWithoutPartialOperation() {
    var a=create(A,"A");UUID id=UUID.randomUUID();
    assertEquals(DomainStatus.PERMISSION_DENIED,assertThrows(DomainException.class,()->as(A,null,store.execute(s->
        s.operations().reserve(a.getId(),id,"CREATE_TYPE"))).block(WAIT)).getStatus());
    var type=new ProjectIssueType(a.getId(),"CUSTOM","Custom","blue",null,"square",40,null,null,UUID.randomUUID());
    var intent=new IssueTypeCreation(id,a.getId(),UUID.randomUUID(),"request","node","digest",type,UUID.randomUUID(),
        null,null,null,"PENDING",new ActionMetadata(null,null),null,null,Map.of());
    assertEquals(DomainStatus.PERMISSION_DENIED,assertThrows(DomainException.class,()->as(A,ACTOR,store.execute(s->
        s.operations().reserve(a.getId(),id,"CREATE_TYPE").then(Mono.defer(()->s.creations().insert(intent))))).block(WAIT)).getStatus());
    assertNull(as(A,ACTOR,store.execute(s->s.operations().find(a.getId(),id))).block(WAIT));
    assertEquals(0L,as(A,ACTOR,store.execute(s->s.creations().recoverable().count())).block(WAIT));
  }

  static String sqlState(Throwable error) {
    for(Throwable cause=error;cause!=null;cause=cause.getCause()) if(cause instanceof R2dbcException sql) return sql.getSqlState();
    return null;
  }

  @Test void journalsAndFencesAreTenantAndProjectBound() {
    var a=create(A,"A");var b=create(B,"B");
    UUID operation=UUID.randomUUID();
    var source=as(A,ACTOR,store.execute(s->s.types().find(a.getId(),"TASK"))).block(WAIT);
    var intent=new IssueTypeDeletion(operation,a.getId(),"TASK",source.generation(),null,null,ACTOR,Map.of(),"PENDING",
        "request","node",new ActionMetadata(null,null),null,null,Map.of(),false);
    as(A,ACTOR,store.execute(s->s.lock(a.getId()).then(s.operations().reserve(a.getId(),operation,"DELETE_TYPE"))
        .then(s.deletions().insert(intent)).then(s.deletions().fence(intent))
        .doOnNext(n->assertEquals(1L,n)))).block(WAIT);
    assertEquals(1L,as(A,ACTOR,store.execute(s->s.deletions().recoverable().count())).block(WAIT));
    var authority=as(A,ACTOR,store.execute(s->s.operationAuthority(a.getId(),operation))).block(WAIT);
    assertEquals(3L,authority.actorVersion());assertEquals(5L,authority.membershipVersion());assertEquals(1L,authority.fence());
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql(
                                    "UPDATE taska.project_type_operations SET actor_auth_version=99"
                                        + " WHERE tenant_id=:t AND id=:id")
        .bind("t",A).bind("id",operation).then())).block(WAIT));
    as(B,ACTOR,store.execute(s->s.deletions().find(a.getId(),operation).doOnNext(x->fail("foreign journal"))
        .then(s.deletions().recoverable().count()).doOnNext(n->assertEquals(0L,n))
        .then(s.deletions().clearFence(intent)).then(s.deletions().terminal(intent,"CANCELLED"))
        .then(s.deletions().touched(intent)))).block(WAIT);
    assertEquals("PENDING",as(A,ACTOR,store.execute(s->s.deletions().pending(a.getId()))).block(WAIT).state());
    assertEquals(operation,as(A,ACTOR,store.execute(s->s.types().find(a.getId(),"TASK"))).block(WAIT).pendingOperationId());
    // Even within one tenant a fence cannot reference an operation owned by another project.
    var other=create(A,"OTHER");
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql(
                                    "UPDATE taska.project_issue_types SET pending_operation_id=:o"
                                        + " WHERE tenant_id=:t AND project_id=:p")
        .bind("o",operation).bind("t",A).bind("p",other.getId()).then())).block(WAIT));
    as(A,ACTOR,store.execute(s->s.deletions().deleteSource(intent).doOnNext(n->assertEquals(1L,n))
        .then(s.deletions().clearFence(intent)).then(s.deletions().terminal(intent,"COMPLETED"))
        .then(s.deletions().released(intent)).then(s.operations().close(a.getId(),operation,"DELETE_TYPE"))
        .then(s.deletions().completedRequest(a.getId(),ACTOR,"TASK","request"))
        .doOnNext(x->assertEquals(operation,x.id())))).block(WAIT);
    assertEquals(0L,as(A,ACTOR,store.execute(s->s.deletions().recoverable().count())).block(WAIT));
    assertEquals(3L,as(B,ACTOR,store.execute(s->s.types().list(b.getId()).count())).block(WAIT));
  }

  @Test void creationJournalRecoveryAndOperationIdentityCannotCrossTenant() {
    var a=create(A,"A");create(B,"B");
    UUID operation=UUID.randomUUID(), workflow=UUID.randomUUID();
    var type=new ProjectIssueType(a.getId(),"CUSTOM","Custom","blue",null,"square",40,null,null,UUID.randomUUID());
    var intent=new IssueTypeCreation(operation,a.getId(),ACTOR,"req","node","digest",type,workflow,
        null,null,null,"PENDING",new ActionMetadata(null,null),null,null,Map.of());
    as(A,ACTOR,store.execute(s->s.lock(a.getId()).then(s.operations().reserve(a.getId(),operation,"CREATE_TYPE"))
        .then(s.creations().insert(intent)).then(s.creations().request(a.getId(),ACTOR,"req"))
        .doOnNext(x->assertEquals(type.generation(),x.type().generation()))
        .then(s.creations().recoverable().count()).doOnNext(n->assertEquals(1L,n)))).block(WAIT);
    as(B,ACTOR,store.execute(s->s.creations().completed(intent,workflow)
        .then(s.creations().cancelled(intent)).then(s.creations().touched(intent))
        .then(s.creations().find(a.getId(),operation)).doOnNext(x->fail("foreign creation"))
        .then(s.operations().active(a.getId())).doOnNext(x->fail("foreign operation")))).block(WAIT);
    assertThrows(Exception.class,()->as(B,ACTOR,store.execute(s->s.operations().close(a.getId(),operation,"CREATE_TYPE"))).block(WAIT));
    assertEquals("PENDING",as(A,ACTOR,store.execute(s->s.creations().find(a.getId(),operation))).block(WAIT).state());
    as(A,ACTOR,store.execute(s->s.creations().completed(intent,workflow)
        .then(s.operations().close(a.getId(),operation,"CREATE_TYPE"))
        .then(s.creations().recoverable().count()).doOnNext(n->assertEquals(0L,n)))).block(WAIT);
    assertThrows(Exception.class,()->as(A,ACTOR,store.execute(s->s.operations().reserve(a.getId(),operation,"CREATE_TYPE"))).block(WAIT));
  }

  @Test void creationCommandTerminalResultAndClosedGateCannotBeRewritten() {
    var project=create(A,"IMMUTABLE");
    UUID operation=UUID.randomUUID(), workflow=UUID.randomUUID();
    var type=new ProjectIssueType(project.getId(),"CUSTOM","Custom","blue",null,"square",40,null,null,UUID.randomUUID());
    var intent=new IssueTypeCreation(operation,project.getId(),ACTOR,"immutable-request","node","digest",type,workflow,
        null,null,null,"PENDING",new ActionMetadata(null,null),null,null,Map.of());
    as(A,ACTOR,store.execute(s->s.lock(project.getId())
        .then(s.operations().reserve(project.getId(),operation,"CREATE_TYPE"))
        .then(s.creations().insert(intent)))).block(WAIT);
    for(String assignment:List.of("name='replaced'","generation=gen_random_uuid()","binding_released=true")) {
      assertThrows(Exception.class,()->operator.sql("UPDATE taska.issue_type_creations SET "+assignment+" WHERE id=:id")
          .bind("id",operation).then().block(WAIT));
    }
    as(A,ACTOR,store.execute(s->s.lock(project.getId())
        .then(s.creations().completed(intent,workflow))
        .then(s.operations().closeExisting(project.getId(),operation,"CREATE_TYPE"))
        .then(s.creations().bindingReleased(intent)))).block(WAIT);
    for(String assignment:List.of("state='PENDING'","resolved_workflow_id=gen_random_uuid()","binding_released=false")) {
      assertThrows(Exception.class,()->operator.sql("UPDATE taska.issue_type_creations SET "+assignment+" WHERE id=:id")
          .bind("id",operation).then().block(WAIT));
    }
    for(String assignment:List.of("active=true","kind='DELETE_TYPE'","project_id=gen_random_uuid()")) {
      assertThrows(Exception.class,()->operator.sql("UPDATE taska.project_type_operations SET "+assignment+" WHERE id=:id")
          .bind("id",operation).then().block(WAIT));
    }
    assertEquals("COMPLETED",as(A,ACTOR,store.execute(s->s.creations().find(project.getId(),operation))).block(WAIT).state());
    assertFalse(as(A,ACTOR,store.execute(s->s.operations().find(project.getId(),operation))).block(WAIT).getActive());
  }

  @Test void selectiveQueryPlansUseTenantLeadingIndexesWithoutPlannerOverrides() {
    for(UUID tenant:List.of(A,B)) {
      sql("INSERT INTO taska.projects(tenant_id,id,project_key,name,created_by) SELECT '"+tenant+"',md5('"+tenant+"'||n::text)::uuid,'P'||n,'plan','"+ACTOR+"' FROM generate_series(1,20000) n");
      sql(
          "INSERT INTO taska.project_members(tenant_id,project_id,user_id,role,added_by) SELECT"
              + " tenant_id,id,md5(project_key)::uuid,'ADMIN',created_by FROM taska.projects WHERE"
              + " tenant_id='"+tenant+"'");
    }
    sql("ANALYZE taska.projects");sql("ANALYZE taska.project_members");
    var keyPlan=as(A,ACTOR,tx.execute(db->db.sql(
                                "EXPLAIN SELECT id FROM taska.projects WHERE tenant_id=:t AND"
                                    + " project_key='P19321'")
        .bind("t",A).map((r,m)->r.get(0,String.class)).all().collectList())).block(WAIT).toString();
    assertTrue(keyPlan.contains("tenant_id"),keyPlan);assertFalse(keyPlan.contains("Seq Scan"),keyPlan);
    assertTrue(keyPlan.contains("projects_tenant_id_project_key_key"),keyPlan);
    var memberPlan=as(A,ACTOR,tx.execute(db->db.sql(
                                "EXPLAIN SELECT project_id FROM taska.project_members WHERE"
                                    + " tenant_id=:t AND user_id=md5('P19321')::uuid")
        .bind("t",A).map((r,m)->r.get(0,String.class)).all().collectList())).block(WAIT).toString();
    assertTrue(memberPlan.contains("project_members_user_idx"),memberPlan);
    assertFalse(memberPlan.contains("Seq Scan"),memberPlan);
  }

  @Test void tenantProfileStartsWithoutLegacyRepositoriesRpcOrSchedulers() {
    try(var app=new SpringApplicationBuilder(ProjectServiceApplication.class).web(WebApplicationType.NONE).profiles("tenant-storage").run(
        "--spring.r2dbc.url=r2dbc:postgresql://"+pg.getHost()+":"+pg.getMappedPort(5432)+"/"+pg.getDatabaseName(),
        "--spring.r2dbc.username=taska_project_app","--spring.r2dbc.password="+APP,
        "--spring.liquibase.url="+pg.getJdbcUrl(),"--spring.liquibase.user=taska_project_deployer","--spring.liquibase.password="+DEPLOY,
        "--spring.grpc.server.port=0","--spring.grpc.server.host=127.0.0.1")) {
      assertNotNull(app.getBean(TenantProjectStore.class));
      assertTrue(app.getBeansOfType(ru.taska.repository.ProjectRepository.class).isEmpty());
      assertTrue(app.getBeansOfType(ru.taska.transport.kafka.OutboxEventScheduler.class).isEmpty());
      assertTrue(app.getBeansOfType(ru.taska.transport.grpc.GrpcProjectService.class).isEmpty());
      assertTrue(app.getBeansOfType(ru.taska.service.IssueTypeCreationCoordinator.class).isEmpty());
    }
  }

  @Test void existingDatabaseIsRejectedWithoutChangingItsBusinessRows() throws Exception {
    // Separate database in this test's container; never target the configured/shared project DB.
    sql("CREATE DATABASE legacy_guard");
    var result=pg.execInContainer("psql","-X","-v","ON_ERROR_STOP=1","-U",pg.getUsername(),"-d","legacy_guard",
        "-v","service=project","-v","schema=taska","-f","/tmp/bootstrap.psql");
    assertEquals(0,result.getExitCode(),result.getStderr());
    String url=pg.getJdbcUrl().replace("/"+pg.getDatabaseName(),"/legacy_guard");
    try(var connection=java.sql.DriverManager.getConnection(url,pg.getUsername(),pg.getPassword());var statement=connection.createStatement()) {
      statement.execute("CREATE SCHEMA project_liquibase AUTHORIZATION taska_project_migrator");
      statement.execute(
          "CREATE TABLE taska.projects(id uuid PRIMARY KEY,project_key text);INSERT INTO"
              + " taska.projects VALUES('00000000-0000-0000-0000-000000000099','KEEP')");
      var migration=new TenantStorageConfiguration().projectTenantLiquibase(url,"taska_project_deployer",DEPLOY);
      migration.setResourceLoader(new org.springframework.core.io.DefaultResourceLoader());
      assertThrows(Exception.class,migration::afterPropertiesSet);
      try(var rows=statement.executeQuery("SELECT project_key FROM taska.projects")) {assertTrue(rows.next());assertEquals("KEEP",rows.getString(1));assertFalse(rows.next());}
      try(var rows=statement.executeQuery(
              "SELECT count(*) FROM information_schema.columns WHERE table_schema='taska' AND"
                  + " table_name='projects' AND column_name='tenant_id'")) {
        rows.next();assertEquals(0L,rows.getLong(1));
      }
    }
  }

  // SQL/transaction regression: primary authority is controlled here; real authority is covered by
  // mTLS E2E.
  TenantProjectApi lifecycleApi(boolean implicit, boolean audited) {
    return lifecycleApi(implicit, audited, org.mockito.Mockito.mock(ManagedDomainReads.class));
  }

  TenantProjectApi lifecycleApi(boolean implicit, boolean audited, ManagedDomainReads reads) {
    var facts=org.mockito.Mockito.mock(ru.taska.capability.TenantDecisionFacts.class);
    org.mockito.Mockito.when(facts.current(org.mockito.ArgumentMatchers.anyString())).thenAnswer(invocation -> Mono.deferContextual(c -> {
      var f=org.mockito.Mockito.mock(ru.taska.capability.TenantDecisionFacts.Frame.class);
      org.mockito.Mockito.when(f.context()).thenReturn(ru.taska.security.tenant.VerifiedTenantContext.require(c));
      org.mockito.Mockito.when(f.implicitAdmin()).thenReturn(implicit);
      org.mockito.Mockito.when(f.membership()).thenReturn(ru.taska.api.b2b.v1.MembershipSnapshot.newBuilder().setVersion("1").build());
      return Mono.just(f);
    }));
    org.mockito.Mockito.when(facts.currentAdministrative(org.mockito.ArgumentMatchers.anyString()))
        .thenAnswer(i -> facts.current("write"));
    org.mockito.Mockito.when(facts.decision(org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any(ru.taska.capability.CapabilityFacts.Target.class),
        org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any())).thenAnswer(invocation -> {
      var role=invocation.getArgument(3,ru.taska.capability.CapabilityFacts.ProjectRole.class);
      if(role!=ru.taska.capability.CapabilityFacts.ProjectRole.ADMIN)
        return Mono.error(new DomainException(DomainStatus.PERMISSION_DENIED,"SCOPE_DENIED"));
      var decision=org.mockito.Mockito.mock(ru.taska.capability.CapabilityEvaluator.Decision.class);
      org.mockito.Mockito.when(decision.auditRequired()).thenReturn(audited);
      org.mockito.Mockito.when(decision.bypassedRestrictions()).thenReturn(Set.of());
      return Mono.just(decision);
    });
    var mapper=new ru.taska.mapper.ProjectMapperImpl();
    org.springframework.test.util.ReflectionTestUtils.setField(mapper,"projectMemberMapper",new ru.taska.mapper.ProjectMemberMapperImpl());
    return new TenantProjectApi(store,facts,reads,
        mapper,null,new ObjectMapper());
  }

  private TenantProjectApi membershipApi() {
    var reads = org.mockito.Mockito.mock(ManagedDomainReads.class);
    org.mockito.Mockito.when(reads.memberships(
        org.mockito.ArgumentMatchers.eq(A), org.mockito.ArgumentMatchers.anyCollection()))
        .thenAnswer(call -> {
          Collection<UUID> users = call.getArgument(1);
          var batch = MembershipValidationBatch.newBuilder().setTenantId(A.toString());
          for (UUID user : users) {
            batch.addItems(MembershipValidation.newBuilder().setUserId(user.toString()).setFound(true)
                .setMembership(MembershipSnapshot.newBuilder()
                    .setState(Membership.StateValue.STATE_ACTIVE).setVersion("1")));
          }
          return Mono.just(batch.build());
        });
    return lifecycleApi(false, false, reads);
  }

  private Mono<Void> revokeAdmin(TenantProjectApi api, UUID project, UUID actor, UUID target, boolean remove) {
    return as(A, actor, api.change(project.toString(), actor.toString(), target.toString(),
        remove ? ru.taska.api.project.v1.ProjectRole.PROJECT_ROLE_UNSPECIFIED
               : ru.taska.api.project.v1.ProjectRole.PROJECT_ROLE_MEMBER,
        remove ? "REMOVE" : "CHANGE"));
  }

  private Map<UUID, ProjectRole> projectRoles(UUID id) {
    return as(A, ACTOR, store.execute(s -> s.members(id)
        .collectMap(m -> m.getUserId(), m -> m.getRole()))).block(WAIT);
  }

  @Test
  void lastActiveAdminCannotBeRemovedOrDemotedEvenWithAnObsoleteGrant() {
    var id = create(A, "LAST").getId();
    UUID stale = UUID.randomUUID(), viewer = UUID.randomUUID();
    as(A, ACTOR, store.execute(s -> s.addMember(id, stale, ProjectRole.ADMIN, ACTOR)
        .then(s.addMember(id, viewer, ProjectRole.VIEWER, ACTOR)))).block(WAIT);
    sql("UPDATE taska.project_members SET root_membership_version=1");
    sql("UPDATE taska.project_members SET root_membership_version=2 WHERE user_id='" + stale + "'");
    var api = membershipApi();
    var before = projectRoles(id);
    for (boolean remove : List.of(false, true)) {
      var denied = assertThrows(DomainException.class,
          () -> revokeAdmin(api, id, viewer, ACTOR, remove).block(WAIT));
      assertEquals(DomainStatus.PERMISSION_DENIED, denied.getStatus());
      var last = assertThrows(DomainException.class,
          () -> revokeAdmin(api, id, ACTOR, ACTOR, remove).block(WAIT));
      assertEquals(DomainStatus.FAILED_PRECONDITION, last.getStatus());
      assertEquals("Last project ADMIN required", last.getMessage());
      assertEquals(before, projectRoles(id));
      assertEquals(0L, operator.sql("SELECT count(*) n FROM taska.outbox_events")
          .map((r, m) -> r.get("n", Long.class)).one().block(WAIT));
    }
  }

  @Test
  void concurrentDemotionAndRemovalPreserveOneAdminAndPublishOnlyTheWinningChange() throws Exception {
    var id = create(A, "RACE").getId();
    UUID other = UUID.randomUUID();
    as(A, ACTOR, store.execute(s -> s.addMember(id, other, ProjectRole.ADMIN, ACTOR))).block(WAIT);
    sql("UPDATE taska.project_members SET root_membership_version=1");
    var api = membershipApi();

    // Both commands must pass their first ACL check before either can change the project.
    try (var lock = java.sql.DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
         var query = lock.prepareStatement("SELECT id FROM taska.projects WHERE id=? FOR UPDATE")) {
      lock.setAutoCommit(false);
      query.setObject(1, id);
      try (var row = query.executeQuery()) {
        assertTrue(row.next());
      }
      var attempts = Mono.zip(
          revokeAdmin(api, id, ACTOR, ACTOR, false).materialize(),
          revokeAdmin(api, id, other, other, true).materialize()).toFuture();
      try {
        Mono.defer(() -> operator.sql("""
            SELECT count(*) n FROM pg_stat_activity
            WHERE datname=current_database() AND usename='taska_project_app'
              AND wait_event_type='Lock' AND query LIKE '%taska.projects%FOR UPDATE%'
            """).map((r, m) -> r.get("n", Long.class)).one())
            .repeatWhen(done -> done.delayElements(Duration.ofMillis(25)))
            .filter(n -> n == 2).next().block(WAIT);
      } finally {
        lock.rollback();
      }
      var results = attempts.get(WAIT.toSeconds(), java.util.concurrent.TimeUnit.SECONDS);
      boolean demoted = results.getT1().isOnComplete();
      assertNotEquals(demoted, results.getT2().isOnComplete());
      var refusal = (demoted ? results.getT2() : results.getT1()).getThrowable();
      var error = org.junit.jupiter.api.Assertions.assertInstanceOf(DomainException.class, refusal);
      assertEquals(DomainStatus.FAILED_PRECONDITION, error.getStatus());
      assertEquals("Last project ADMIN required", refusal.getMessage());
      assertEquals(demoted ? Map.of(ACTOR, ProjectRole.MEMBER, other, ProjectRole.ADMIN)
                           : Map.of(ACTOR, ProjectRole.ADMIN), projectRoles(id));
      var event = operator.sql("""
          SELECT tenant_id,aggregate_id,event_type,payload->>'userId' AS target,payload->>'role' AS role
          FROM taska.outbox_events
          """).fetch().all().single().block(WAIT);
      assertEquals(A, event.get("tenant_id"));
      assertEquals(id, event.get("aggregate_id"));
      assertEquals(demoted ? "MemberUpdated" : "MemberRemoved", event.get("event_type"));
      assertEquals((demoted ? ACTOR : other).toString(), event.get("target"));
      assertEquals(demoted ? "MEMBER" : null, event.get("role"));
    }
  }

  ru.taska.api.project.v1.ProjectResponse transition(TenantProjectApi api,UUID tenant,UUID actor,UUID id,
      boolean archive,Integer version,String key) {
    return as(tenant,actor,api.lifecycle(id.toString(),actor.toString(),archive,version,key)).block(WAIT);
  }

  @Test void lifecycleEffectiveAdminReplayPreservesDataQuotaAndAudits() {
    var p=create(A,"LIFE");
    sql("DELETE FROM taska.project_members WHERE project_id='"+p.getId()+"'");
    var api=lifecycleApi(true,true);var key=UUID.randomUUID().toString();
    var archived=transition(api,A,ACTOR,p.getId(),true,p.getVersion(),key);
    assertTrue(archived.hasArchivedAt());assertEquals(p.getVersion()+1,archived.getVersion());
    var restored=transition(api,A,ACTOR,p.getId(),false,archived.getVersion(),UUID.randomUUID().toString());
    assertFalse(restored.hasArchivedAt());assertEquals(archived.getVersion()+1,restored.getVersion());
    assertEquals(archived,transition(api,A,ACTOR,p.getId(),true,p.getVersion(),key));
    assertEquals(restored,transition(api,A,ACTOR,p.getId(),false,restored.getVersion(),UUID.randomUUID().toString()));
    assertEquals(1L,as(A,ACTOR,store.execute(TenantProjectStore.Session::countProjects)).block(WAIT));
    assertEquals(2L,as(A,ACTOR,store.execute(q->q.eventIds(p.getId()).count())).block(WAIT));
    assertTrue(as(A,ACTOR,store.execute(q->q.settings(p.getId()))).block(WAIT).contains("retained"));
    assertEquals(3L,as(A,ACTOR,store.execute(q->q.types().list(p.getId()).count())).block(WAIT));
    assertEquals(4L,operator.sql("SELECT count(*) n FROM taska.project_authorization_audit").map((r,m)->r.get("n",Long.class)).one().block(WAIT));
    var conflict=assertThrows(DomainException.class,()->transition(api,A,ACTOR,p.getId(),false,p.getVersion(),key));
    assertEquals("IDEMPOTENCY_CONFLICT",conflict.getDetails().get("code"));
  }

  @Test void lifecycleDeniedForeignStaleAndMissingVersionHaveNoEffects() {
    var p=create(A,"LIFE");var foreign=create(B,"OTHER");var api=lifecycleApi(false,false);
    sql("UPDATE taska.project_members SET root_membership_version=1 WHERE project_id='"+p.getId()+"'");
    assertEquals(DomainStatus.NOT_FOUND,assertThrows(DomainException.class,()->
        transition(api,A,ACTOR,foreign.getId(),true,0,UUID.randomUUID().toString())).getStatus());
    assertEquals(DomainStatus.PERMISSION_DENIED,assertThrows(DomainException.class,()->
        transition(api,A,UUID.randomUUID(),p.getId(),true,0,UUID.randomUUID().toString())).getStatus());
    assertEquals(DomainStatus.FAILED_PRECONDITION,assertThrows(DomainException.class,()->
        transition(api,A,ACTOR,p.getId(),true,null,UUID.randomUUID().toString())).getStatus());
    assertEquals(DomainStatus.ABORTED,assertThrows(DomainException.class,()->
        transition(api,A,ACTOR,p.getId(),true,9,UUID.randomUUID().toString())).getStatus());
    assertNull(as(A,ACTOR,store.execute(q->q.find(p.getId()))).block(WAIT).getArchivedAt());
    assertEquals(0L,as(A,ACTOR,store.execute(q->q.eventIds(p.getId()).count())).block(WAIT));
    // A grant from an earlier root membership incarnation is insufficient.
    sql("UPDATE taska.project_members SET root_membership_version=2 WHERE project_id='"+p.getId()+"'");
    assertEquals(DomainStatus.PERMISSION_DENIED,assertThrows(DomainException.class,()->
        transition(api,A,ACTOR,p.getId(),true,0,UUID.randomUUID().toString())).getStatus());
  }

  @Test void lifecycleParallelCommandsDoNotOverwriteAndReceiptFailureRollsBack() {
    var p=create(A,"LIFE");var api=lifecycleApi(true,false);
    var results=Flux.merge(as(A,ACTOR,api.lifecycle(p.getId().toString(),ACTOR.toString(),true,0,UUID.randomUUID().toString())).materialize(),
        as(A,ACTOR,api.lifecycle(p.getId().toString(),ACTOR.toString(),true,0,UUID.randomUUID().toString())).materialize())
        .filter(signal->!signal.isOnComplete()).collectList().block(WAIT);
    assertEquals(1,results.stream().filter(Signal::isOnNext).count());
    assertEquals(1,results.stream().filter(Signal::isOnError).count());
    var archived=as(A,ACTOR,store.execute(q->q.find(p.getId()))).block(WAIT);
    var rejected=UUID.randomUUID().toString();
    sql(
        "ALTER TABLE taska.project_lifecycle_commands ADD CONSTRAINT injected_receipt_failure"
            + " CHECK(command_key<>'"+rejected+"'::uuid)");
    try { assertThrows(Exception.class,()->transition(api,A,ACTOR,p.getId(),false,archived.getVersion(),rejected)); }
    finally { sql("ALTER TABLE taska.project_lifecycle_commands DROP CONSTRAINT injected_receipt_failure"); }
    var after=as(A,ACTOR,store.execute(q->q.find(p.getId()))).block(WAIT);
    assertEquals(archived.getVersion(),after.getVersion());assertEquals(archived.getArchivedAt(),after.getArchivedAt());
    assertEquals(1L,as(A,ACTOR,store.execute(q->q.eventIds(p.getId()).count())).block(WAIT));
    assertFalse(transition(api,A,ACTOR,p.getId(),false,archived.getVersion(),rejected).hasArchivedAt());
    assertThrows(Exception.class,()->as(A,ACTOR,tx.execute(db->db.sql(
                                    "UPDATE taska.project_lifecycle_commands SET"
                                        + " action='project.restore'").then())).block(WAIT));
    assertEquals(0L,raw.sql("SELECT count(*) n FROM taska.project_lifecycle_commands").map((r,m)->r.get("n",Long.class)).one().block(WAIT));
  }

  ru.taska.api.b2b.v1.DeleteProjectRpcRequest deleteRequest(
      Project p, UUID key, int version, String confirmed) {
    return ru.taska.api.b2b.v1.DeleteProjectRpcRequest.newBuilder()
        .setProjectId(p.getId().toString())
        .setConfirmed(true)
        .setConfirmedProjectKey(confirmed)
        .setMutation(
            ru.taska.api.b2b.v1.MutationOptions.newBuilder()
                .setIdempotencyKey(key.toString())
                .setExpectedVersion(Integer.toString(version)))
        .build();

}

  @Test
  void deletionAdmissionIsVersionedScopedAndReplayDoesNotDuplicateIntent() {
    var p = create(A, "DELETE");
    var b = create(B, "DELETE");
    var owners = org.mockito.Mockito.mock(ProjectDeletions.Owners.class);
    var api = lifecycleApi(true, true);
    var deletion = new ProjectDeletions(store, api, owners);
    var key = UUID.randomUUID();
    assertEquals(
        "VERSION_CONFLICT",
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            deletion.start(deleteRequest(p, key, p.getVersion() + 1, "DELETE")))
                        .block(WAIT))
            .getDetails()
            .get("code"));
    assertEquals(
        "CONFIRMATION_REQUIRED",
        assertThrows(
                DomainException.class,
                () ->
                    as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "WRONG")))
                        .block(WAIT))
            .getDetails()
            .get("code"));
    assertEquals(
        DomainStatus.NOT_FOUND,
        assertThrows(
                DomainException.class,
                () ->
                    as(A, ACTOR, deletion.start(deleteRequest(b, key, b.getVersion(), "DELETE")))
                        .block(WAIT))
            .getStatus());
    assertEquals(
        0L,
        operator
            .sql("SELECT count(*) n FROM taska.project_deletion_operations")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    var op =
        as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "DELETE"))).block(WAIT);
    assertEquals(
        op,
        as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "DELETE"))).block(WAIT));
    assertEquals(
        "PROJECT_DELETING",
        assertThrows(
                DomainException.class,
                () ->
                    as(
                            A,
                            ACTOR,
                            deletion.start(
                                deleteRequest(p, UUID.randomUUID(), p.getVersion(), "DELETE")))
                        .block(WAIT))
            .getDetails()
            .get("code"));
    assertEquals(1L, as(A, ACTOR, store.execute(q -> q.eventIds(p.getId()).count())).block(WAIT));
    assertThrows(
        Exception.class,
        () -> as(A, ACTOR, store.execute(q -> q.settings(p.getId(), "{}", ACTOR))).block(WAIT));
    assertThrows(
        Exception.class,
        () ->
            as(
                    A,
                    ACTOR,
                    tx.execute(
                        db ->
                            db.sql("DELETE FROM taska.projects WHERE tenant_id=:t AND id=:p")
                                .bind("t", A)
                                .bind("p", p.getId())
                                .then()))
                .block(WAIT));
    assertNotNull(as(B, ACTOR, store.execute(q -> q.find(b.getId()))).block(WAIT));
    assertEquals(0, as(A, ACTOR, api.list(ACTOR.toString())).block(WAIT).getProjectResponseCount());
    assertEquals(1, as(B, ACTOR, api.list(ACTOR.toString())).block(WAIT).getProjectResponseCount());
    org.mockito.Mockito.verifyNoInteractions(owners);
  }

  @Test
  void archivedProjectsAndDeletionSummariesRespectCurrentPrincipalAndTenant() {
    var p = create(A, "HIDE");
    var admin = lifecycleApi(true, false);
    var member = lifecycleApi(false, false);
    var owner = new ProjectDeletions(store, admin, org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    var archived = transition(admin, A, ACTOR, p.getId(), true, p.getVersion(), UUID.randomUUID().toString());
    assertEquals(0, as(A, ACTOR, admin.list(ACTOR.toString())).block(WAIT).getProjectResponseCount());
    var list = as(A, ACTOR, admin.list(ACTOR.toString(), true)).block(WAIT);
    assertEquals(archived.getVersion(), list.getProjectResponse(0).getVersion());
    assertTrue(list.getProjectResponse(0).hasArchivedAt());
    var op = as(A, ACTOR, owner.start(deleteRequest(p, UUID.randomUUID(), archived.getVersion(), "HIDE"))).block(WAIT);
    var summary = as(A, ACTOR, member.list(ACTOR.toString())).block(WAIT).getDeletions(0);
    assertEquals(op.getId(), summary.getOperationId());
    assertEquals("HIDE", summary.getProjectKey());
    assertEquals("Test", summary.getName());
    assertEquals("STATE_RUNNING", summary.getState().name());
    assertFalse(summary.hasFailureCode());
    var other = UUID.randomUUID();
    var forAdmin = as(A, other, admin.list(other.toString(), true)).block(WAIT);
    assertEquals(List.of(summary), forAdmin.getDeletionsList());
    assertEquals(0, forAdmin.getProjectResponseCount());
    assertEquals(0, as(A, other, member.list(other.toString())).block(WAIT).getDeletionsCount());
    assertEquals(0, as(B, ACTOR, admin.list(ACTOR.toString())).block(WAIT).getDeletionsCount());
    assertEquals(0, as(A, ACTOR, admin.list(ACTOR.toString(), true, false)).block(WAIT).getDeletionsCount());
    var client = new ProjectDeletions(store, member, org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    for (UUID id : List.of(UUID.fromString(op.getId()), UUID.randomUUID())) {
      var missing = assertThrows(DomainException.class, () -> as(A, other, client.get(id)).block(WAIT));
      assertEquals(DomainStatus.NOT_FOUND, missing.getStatus());
      assertEquals("RESOURCE_NOT_FOUND", missing.getDetails().get("code"));
    }
    assertEquals(op, as(A, ACTOR, owner.get(UUID.fromString(op.getId()))).block(WAIT));
  }

  @Test
  void deletionFailureProjectionDistinguishesIntegrityMissingAndTransientFailures() {
    var p = create(A, "ERRORS");
    var deletion =
        new ProjectDeletions(
            store,
            lifecycleApi(true, true),
            org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    var op =
        as(A, ACTOR, deletion.start(deleteRequest(p, UUID.randomUUID(), p.getVersion(), "ERRORS")))
            .block(WAIT);
    var codes =
        Map.of(
            "DATA_LOSS",
            "INVALID_STATE",
            "NOT_FOUND",
            "RESOURCE_NOT_FOUND",
            "UNAVAILABLE",
            "DEPENDENCY_UNAVAILABLE",
            "PERMISSION_DENIED",
            "SCOPE_DENIED");
    for (var code : codes.entrySet()) {
      boolean manual = Set.of("DATA_LOSS", "NOT_FOUND").contains(code.getKey());
      operator
          .sql(
              "UPDATE taska.project_deletion_operations SET last_code=:c,manual_review=:m WHERE"
                  + " id=:id")
          .bind("c", code.getKey())
          .bind("m", manual)
          .bind("id", UUID.fromString(op.getId()))
          .then()
          .block(WAIT);
      var projected = as(A, ACTOR, deletion.get(UUID.fromString(op.getId()))).block(WAIT);
      assertEquals("ERROR_CODE_" + code.getValue(), projected.getFailureCode().name());
      assertEquals(manual ? "STATE_MANUAL_REVIEW" : "STATE_RUNNING", projected.getState().name());
      var entry = as(A, ACTOR, lifecycleApi(true, false).list(ACTOR.toString())).block(WAIT).getDeletions(0);
      assertEquals(projected.getState(), entry.getState());
      assertEquals(projected.getFailureCode(), entry.getFailureCode());
    }
  }

  @Test
  void deletionTriggerIsBoundToTheMigratorAndCannotBeReusedByTheApplication() {
    var boundary = raw.sql("""
        SELECT current_user AS caller, owner.rolname AS owner_name,
               owner.rolcanlogin OR owner.rolsuper OR owner.rolbypassrls AS privileged,
               fn.prosecdef AND fn.proconfig @> ARRAY['search_path=pg_catalog'] AS confined,
               src.relrowsecurity AND src.relforcerowsecurity AS forced_rls,
               has_function_privilege(current_user,fn.oid,'EXECUTE') AS callable,
               has_table_privilege(current_user,'taska.project_deletion_work',
                 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER') AS writable
          FROM pg_catalog.pg_trigger tr
          JOIN pg_catalog.pg_class src ON src.oid=tr.tgrelid
          JOIN pg_catalog.pg_proc fn ON fn.oid=tr.tgfoid
          JOIN pg_catalog.pg_roles owner ON owner.oid=fn.proowner
         WHERE tr.tgrelid='taska.project_deletion_operations'::regclass
           AND tr.tgfoid='taska.track_project_deletion()'::regprocedure
           AND tr.tgname='track_project_deletion'
        """).fetch().one().block(WAIT);
    assertNotNull(boundary);
    assertEquals("taska_project_app", boundary.get("caller"));
    assertEquals("taska_project_migrator", boundary.get("owner_name"));
    assertEquals(false, boundary.get("privileged"));
    assertEquals(true, boundary.get("confined"));
    assertEquals(true, boundary.get("forced_rls"));
    assertEquals(false, boundary.get("callable"));
    assertEquals(false, boundary.get("writable"));

    var project = create(A, "BOUNDARY");
    var deletion = new ProjectDeletions(store, lifecycleApi(true, false),
        org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    var op = as(A, ACTOR, deletion.start(deleteRequest(
        project, UUID.randomUUID(), project.getVersion(), "BOUNDARY"))).block(WAIT);
    assertEquals(0L, as(B, ACTOR, tx.execute(db -> db.sql("""
        UPDATE taska.project_deletion_operations SET state='SUCCEEDED'
         WHERE tenant_id=:tenant AND id=:id
        """).bind("tenant", A).bind("id", UUID.fromString(op.getId()))
        .fetch().rowsUpdated())).block(WAIT));
    assertEquals(List.of(A), new ru.taska.projectbootstrap.ProjectDeletionDirectory(pool).page(null).block(WAIT));
  }

  @Test
  void onlyCommittedUnfinishedDeletionsAreDiscoverableWithoutTenantAuthority() {
    var directory = new ru.taska.projectbootstrap.ProjectDeletionDirectory(pool);
    var p = create(A, "FIRST");
    var q = create(A, "SECOND");
    var deletion = new ProjectDeletions(store, lifecycleApi(true, false),
        org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    var rejected = deleteRequest(p, UUID.randomUUID(), p.getVersion(), "WRONG");
    assertThrows(DomainException.class, () -> as(A, ACTOR, deletion.start(rejected)).block(WAIT));
    assertEquals(List.of(), directory.page(null).block(WAIT));
    var first = as(A, ACTOR, deletion.start(deleteRequest(p, UUID.randomUUID(), p.getVersion(), "FIRST"))).block(WAIT);
    as(A, ACTOR, deletion.start(deleteRequest(q, UUID.randomUUID(), q.getVersion(), "SECOND"))).block(WAIT);
    assertEquals(List.of(A), directory.page(null).block(WAIT));
    assertEquals(List.of(), directory.page(A).block(WAIT));
    assertThrows(org.springframework.dao.DataAccessException.class,
        () -> raw.sql("SELECT * FROM taska.project_deletion_work").fetch().all().collectList().block(WAIT));
    assertEquals(0L, raw.sql("SELECT count(*) n FROM taska.project_deletion_operations")
        .map((r,m) -> r.get("n", Long.class)).one().block(WAIT));
    sql("UPDATE taska.project_deletion_operations SET state='SUCCEEDED' WHERE id='" + first.getId() + "'");
    assertEquals(List.of(A), directory.page(null).block(WAIT));
    sql("UPDATE taska.project_deletion_operations SET state='SUCCEEDED' WHERE tenant_id='" + A + "'");
    assertEquals(List.of(), directory.page(null).block(WAIT));
  }

  @Test
  void tenantDeletionNeedsFreshParentProofAfterEnqueueAndBeforeProjectRemoval() {
    var project = create(A, "HOLD").getId();
    var other = create(B, "HOLD").getId();
    UUID parent = UUID.randomUUID();
    var clients = new org.springframework.beans.factory.support.DefaultListableBeanFactory()
        .getBeanProvider(ru.taska.capability.ManagedDomainReads.class);
    var enqueue = new ProjectTenantCleanup(clients, pool);
    assertFalse(cleanup(A, enqueue.clean(A, parent, ACTOR)).block(WAIT));
    var owners = org.mockito.Mockito.mock(ProjectDeletions.Owners.class);
    var deletion = new ProjectDeletions(store, lifecycleApi(true, true), owners);
    var id = cleanup(A, deletion.pending()).block(WAIT).getFirst();
    assertTrue(cleanup(B, deletion.pending()).block(WAIT).isEmpty());
    var proof = TenantCleanupProof.newBuilder()
        .setOwner("project-service")
        .setTenantId(A.toString())
        .setOperationId(parent.toString())
        .setInitiatorId(ACTOR.toString())
        .build();
    var current = new java.util.concurrent.atomic.AtomicReference<TenantCleanupProof>();
    org.mockito.Mockito.when(owners.tenantCleanup(A, parent))
        .thenReturn(Mono.defer(() -> Mono.justOrEmpty(current.get())));
    assertEquals(DomainStatus.PERMISSION_DENIED, assertThrows(DomainException.class,
        () -> cleanup(A, deletion.recover(id)).block(WAIT)).getStatus());
    assertThrows(DomainException.class,
        () -> cleanup(A, deletion.inspect(project, id)).block(WAIT));
    for (var mismatch : List.of(
        proof.toBuilder().setOwner("issue-service").build(),
        proof.toBuilder().setTenantId(B.toString()).build(),
        proof.toBuilder().setOperationId(id.toString()).build(),
        proof.toBuilder().setInitiatorId(UUID.randomUUID().toString()).build())) {
      current.set(mismatch);
      assertThrows(DomainException.class,
          () -> cleanup(A, deletion.inspect(project, id)).block(WAIT));
    }
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.never()).issues(A, project, id);
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.never()).workflows(A, project, id);

    current.set(proof);
    assertTrue(cleanup(A, deletion.inspect(project, id)).block(WAIT).getAccepted());
    org.mockito.Mockito.when(owners.issues(A, project, id)).thenReturn(Mono.just(true));
    org.mockito.Mockito.when(owners.workflows(A, project, id))
        .thenReturn(Mono.just(true).doOnNext(done -> current.set(null)));
    assertEquals(DomainStatus.PERMISSION_DENIED, assertThrows(DomainException.class,
        () -> cleanup(A, deletion.recover(id)).block(WAIT)).getStatus());
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.never()).removeProject(A, project, id);
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.never()).releaseQuota(A, project, id);
    assertEquals(List.of(id), cleanup(A, deletion.pending()).block(WAIT));
    assertNotNull(as(A, ACTOR, store.execute(s -> s.find(project))).block(WAIT));
    assertNotNull(as(B, ACTOR, store.execute(s -> s.find(other))).block(WAIT));

    current.set(proof);
    org.mockito.Mockito.when(owners.removeProject(A, project, id)).thenReturn(Mono.empty());
    org.mockito.Mockito.when(owners.releaseQuota(A, project, id)).thenReturn(Mono.empty());
    var resumed = cleanup(A, deletion.recover(id)).block(WAIT);
    assertEquals(id.toString(), resumed.getId());
    assertEquals("STATE_SUCCEEDED", resumed.getState().name());
    current.set(null);
    assertEquals(resumed, cleanup(A, deletion.recover(id)).block(WAIT));
    org.mockito.Mockito.verify(owners).issues(A, project, id);
    org.mockito.Mockito.verify(owners).workflows(A, project, id);
    org.mockito.Mockito.verify(owners).removeProject(A, project, id);
    org.mockito.Mockito.verify(owners).releaseQuota(A, project, id);
  }

  @Test
  void deletionRecoveryRetainsIssueAckWhileWorkflowIsPending() {
    var p = create(A, "RESUME");
    var owners = org.mockito.Mockito.mock(ProjectDeletions.Owners.class);
    var deletion = new ProjectDeletions(store, lifecycleApi(true, true), owners);
    var op =
        as(A, ACTOR, deletion.start(deleteRequest(p, UUID.randomUUID(), p.getVersion(), "RESUME")))
            .block(WAIT);
    UUID id = UUID.fromString(op.getId());
    operator
        .sql("UPDATE taska.project_deletion_operations SET issue_done=true WHERE id=:id")
        .bind("id", id)
        .then()
        .block(WAIT);
    org.mockito.Mockito.when(owners.workflows(A, p.getId(), id))
        .thenReturn(Mono.just(false), Mono.just(true));
    org.mockito.Mockito.when(owners.removeProject(A, p.getId(), id)).thenReturn(Mono.empty());
    org.mockito.Mockito.when(owners.releaseQuota(A, p.getId(), id)).thenReturn(Mono.empty());
    var pending =
        assertThrows(
            DomainException.class,
            () ->
                ru.taska.security.tenant.ProjectTestContext.cleanup(A, deletion.recover(id))
                    .block(WAIT));
    assertEquals(DomainStatus.UNAVAILABLE, pending.getStatus());
    assertEquals("STATE_RUNNING", as(A, ACTOR, deletion.get(id)).block(WAIT).getState().name());
    assertEquals(
        "STATE_SUCCEEDED",
        ru.taska.security.tenant.ProjectTestContext.cleanup(A, deletion.recover(id))
            .block(WAIT)
            .getState()
            .name());
    ru.taska.security.tenant.ProjectTestContext.cleanup(A, deletion.recover(id)).block(WAIT);
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.never()).issues(A, p.getId(), id);
    org.mockito.Mockito.verify(owners, org.mockito.Mockito.times(2)).workflows(A, p.getId(), id);
    org.mockito.Mockito.verify(owners).removeProject(A, p.getId(), id);
    org.mockito.Mockito.verify(owners).releaseQuota(A, p.getId(), id);
  }

  @Test
  void completedDeletionReplayIsStillBoundToItsActorAndOriginalKey() {
    var p = create(A, "REPLAY");
    var owners = org.mockito.Mockito.mock(ProjectDeletions.Owners.class);
    var deletion = new ProjectDeletions(store, lifecycleApi(true, false), owners);
    var key = UUID.randomUUID();
    var original =
        as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "REPLAY"))).block(WAIT);
    // Завершённое состояние fixture; фактические owner effects проверяет native E2E.
    operator
        .sql(
            "UPDATE taska.project_deletion_operations SET"
                + " state='RESOURCES_DELETED',issue_done=true,workflow_done=true WHERE id=:id")
        .bind("id", UUID.fromString(original.getId()))
        .then()
        .block(WAIT);
    for (String table : List.of("project_settings", "project_members", "project_issue_types")) {
      operator
          .sql("DELETE FROM taska." + table + " WHERE tenant_id=:t AND project_id=:p")
          .bind("t", A)
          .bind("p", p.getId())
          .then()
          .block(WAIT);
    }
    operator
        .sql("DELETE FROM taska.projects WHERE tenant_id=:t AND id=:p")
        .bind("t", A)
        .bind("p", p.getId())
        .then()
        .block(WAIT);
    operator
        .sql("UPDATE taska.project_deletion_operations SET state='SUCCEEDED' WHERE id=:id")
        .bind("id", UUID.fromString(original.getId()))
        .then()
        .block(WAIT);
    var replay =
        as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "REPLAY"))).block(WAIT);
    assertEquals(original.getId(), replay.getId());
    assertEquals("STATE_SUCCEEDED", replay.getState().name());
    for (var candidate : List.of(ACTOR, UUID.randomUUID())) {
      UUID requestKey = candidate.equals(ACTOR) ? UUID.randomUUID() : key;
      assertEquals(
          DomainStatus.NOT_FOUND,
          assertThrows(
                  DomainException.class,
                  () ->
                      as(
                              A,
                              candidate,
                              deletion.start(
                                  deleteRequest(p, requestKey, p.getVersion(), "REPLAY")))
                          .block(WAIT))
              .getStatus());
    }
    assertEquals(
        1L,
        operator
            .sql("SELECT count(*) n FROM taska.project_deletion_operations")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    org.mockito.Mockito.verifyNoInteractions(owners);
  }

  @Test
  void deletionReceiptFailureRollsBackAdmissionAndAudit() {
    var p = create(A, "ROLLBACK");
    var key = UUID.randomUUID();
    var deletion =
        new ProjectDeletions(
            store,
            lifecycleApi(true, true),
            org.mockito.Mockito.mock(ProjectDeletions.Owners.class));
    sql(
        "ALTER TABLE taska.project_deletion_operations ADD CONSTRAINT rejected_delete"
            + " CHECK(request_key<>'"
            + key
            + "'::uuid)");
    try {
      assertThrows(
          Exception.class,
          () ->
              as(A, ACTOR, deletion.start(deleteRequest(p, key, p.getVersion(), "ROLLBACK")))
                  .block(WAIT));
    } finally {
      sql("ALTER TABLE taska.project_deletion_operations DROP CONSTRAINT rejected_delete");
    }
    assertEquals(
        0L,
        operator
            .sql("SELECT count(*) n FROM taska.project_deletion_operations")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    assertEquals(
        0L,
        operator
            .sql("SELECT count(*) n FROM taska.project_authorization_audit")
            .map((r, m) -> r.get("n", Long.class))
            .one()
            .block(WAIT));
    as(A, ACTOR, store.execute(q -> q.settings(p.getId(), "{}", ACTOR))).block(WAIT);
  }
  @Test
  void fullSearchScopeIncludesReadableArchivedProjectsWithoutChangingDefaultList() {
    var archived = create(A, "ARCH");
    create(B, "OTHER");
    sql("UPDATE taska.project_members SET root_membership_version=1");
    sql("UPDATE taska.projects SET archived_at=now() WHERE tenant_id='" + A + "' AND id='" + archived.getId() + "'");
    var api = lifecycleApi(false, false);
    var normal = as(A, ACTOR, api.list(ACTOR.toString())).block(WAIT);
    assertEquals(0, normal.getProjectResponseCount());
    assertTrue(normal.hasIncludesArchived());
    assertFalse(normal.getIncludesArchived());
    var scope = as(A, ACTOR, api.list(ACTOR.toString(), true)).block(WAIT);
    assertTrue(scope.getIncludesArchived());
    assertEquals(1, scope.getProjectResponseCount());
    assertEquals(archived.getId().toString(), scope.getProjectResponse(0).getId());
  }

}
