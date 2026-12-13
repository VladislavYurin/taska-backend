package ru.taska.tenant;

import static ru.taska.tenant.TenantRegistryService.*;

import java.time.*;
import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.capability.Action;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

/** Authorization on enqueue, build and retrieval. Only stable identity references are retained. */
final class TenantExports {
  private final TenantTransactionExecutor tx;
  private final WorkspaceSources sources;
  private final RpcTrustBackend authority;

  TenantExports(TenantTransactionExecutor tx, WorkspaceSources sources, RpcTrustBackend authority) {
    this.tx = tx;
    this.sources = sources;
    this.authority = authority;
  }

  record Access(
      UUID tenant,
      UUID actor,
      long generation,
      boolean administrator,
      TrustedTenantContext identity,
      boolean enabled) {}

  record Job(
      UUID id,
      UUID tenant,
      UUID actor,
      long generation,
      boolean administrator,
      boolean files,
      Set<UUID> scope,
      TrustedTenantContext identity,
      Export response) {}

  private static DomainException denied() {
    return fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
  }

  private static DomainException missing() {
    return fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND");
  }

  private Mono<Access> access(UUID tenant, String action) {
    return VerifiedTenantContext.current()
        .flatMap(
            c -> {
              if (!tenant.toString().equals(c.tenantId()))
                return Mono.error(fail(DomainStatus.PERMISSION_DENIED, "TENANT_MISMATCH"));
              if (!action.equals(c.action())
                  || c.actorId() == null
                  || !c.scopes().contains(action.equals("createTenantExport") ? "write" : "read"))
                return Mono.error(denied());
              return access(tenant, RpcContextBridge.details(c).getContext());
            });
  }

  private Mono<Access> access(UUID tenant, TrustedTenantContext c) {
    return access(tx, tenant, c, "createTenantExport".equals(c.getAction()));
  }

  static Mono<Capability> createCapability(
      TenantTransactionExecutor tx, UUID tenant, TrustedTenantContext claims,
      Collection<String> currentScopes) {
    if (!claims.getScopesList().contains("write") || !currentScopes.contains("write")) {
      return Mono.just(createDenial(ErrorCode.ERROR_CODE_SCOPE_DENIED));
    }
    return access(tx, tenant, claims, true)
        .map(scope -> scope.enabled()
            ? Capability.newBuilder().setAction(Action.EXPORT_CREATE.wire()).setAllowed(true).build()
            : createDenial(ErrorCode.ERROR_CODE_CAPABILITY_DISABLED).toBuilder()
                .addDisabledFlags("EXPORT").build())
        .onErrorResume(DomainException.class, error -> {
          if (error.getStatus() == DomainStatus.PERMISSION_DENIED)
            return Mono.just(createDenial(ErrorCode.ERROR_CODE_SCOPE_DENIED));
          return Mono.error(error);
        });
  }

  private static Capability createDenial(ErrorCode code) {
    return Capability.newBuilder().setAction(Action.EXPORT_CREATE.wire()).addDenialCodes(code).build();
  }

  private static Mono<Access> access(
      TenantTransactionExecutor tx, UUID tenant, TrustedTenantContext c, boolean creating) {
    boolean platform = creating
        ? TenantRenameService.administrative(c, tenant)
        : administrativeRead(c, tenant);
    if (!platform && (c.hasAdministrativeScope() || !TenantRenameService.ordinary(c)))
      return Mono.error(denied());
    UUID actor = uuid(c.getActorUserId());
    return tx.execute(
        db ->
            db.sql(
                    """
                    SELECT m.role,coalesce(m.version,0) AS generation,
                      (SELECT value::text::boolean FROM taska.platform_configuration_versions WHERE key='EXPORT'
                        AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1) AS enabled
                    FROM taska.tenants t LEFT JOIN taska.tenant_memberships m
                      ON m.tenant_id=t.id AND m.user_id=:actor AND m.status='ACTIVE'
                    WHERE t.id=:t AND t.lifecycle='ACTIVE' AND (:platform OR m.version::text=:generation)
                      AND (NOT EXISTS (SELECT 1 FROM taska.tenant_restrictions r WHERE r.tenant_id=t.id
                          AND r.kind IN ('PLATFORM_BLOCK','OWNER_PAUSE') AND r.active)
                        OR (SELECT value::text::boolean FROM taska.platform_configuration_versions WHERE key='READ_WHILE_RESTRICTED'
                            AND effective_at<=clock_timestamp() ORDER BY effective_at DESC,version DESC LIMIT 1))
                    """)
                .bind("actor", actor)
                .bind("t", tenant)
                .bind("platform", platform)
                .bind("generation", c.getMembershipGeneration())
                .fetch()
                .one()
                .switchIfEmpty(Mono.error(denied()))
                .map(
                    r ->
                        new Access(
                            tenant,
                            actor,
                            platform ? 0L : (Long) r.get("generation"),
                            platform || "TENANT_ADMIN".equals(r.get("role")),
                            c,
                            Boolean.TRUE.equals(r.get("enabled")))));
  }

  private static final String FIELDS =
      """
      id,tenant_id,actor_id,membership_version,tenant_admin,include_attachments,scope_snapshot,
      actor_reference,created_at,expires_at,size_bytes,
      CASE WHEN expires_at<=clock_timestamp() THEN 'EXPIRED' ELSE state END AS visible
      """;

  static Job job(Map<String, Object> r) {
    var id = (UUID) r.get("id");
    var tenant = (UUID) r.get("tenant_id");
    var export =
        Export.newBuilder()
            .setId(id.toString())
            .setTenantId(tenant.toString())
            .setCreatedAt(((OffsetDateTime) r.get("created_at")).toInstant().toString())
            .setState(Export.StateValue.valueOf("STATE_" + r.get("visible")));
    if (r.get("expires_at") != null)
      export.setExpiresAt(((OffsetDateTime) r.get("expires_at")).toInstant().toString());
    if (export.getState() == Export.StateValue.STATE_READY)
      export
          .setSizeBytes(r.get("size_bytes").toString())
          .setDownloadPath("/api/v1/tenants/" + tenant + "/exports/" + id + "/content");
    try {
      return new Job(
          id,
          tenant,
          (UUID) r.get("actor_id"),
          (Long) r.get("membership_version"),
          (Boolean) r.get("tenant_admin"),
          (Boolean) r.get("include_attachments"),
          Set.of((UUID[]) r.get("scope_snapshot")),
          TrustedTenantContext.parseFrom(binary(r.get("actor_reference"))),
          export.build());
    } catch (com.google.protobuf.InvalidProtocolBufferException e) {
      throw denied();
    }
  }

  private static Mono<Job> find(DatabaseClient db, Access a, UUID key, boolean replay) {
    return db.sql(
            "SELECT "
                + FIELDS
                + " FROM taska.tenant_exports WHERE tenant_id=:t AND actor_id=:actor AND "
                + (replay ? "operation_id" : "id")
                + "=:id")
        .bind("t", a.tenant())
        .bind("actor", a.actor())
        .bind("id", key)
        .fetch()
        .one()
        .map(TenantExports::job);
  }

  static Mono<Job> running(DatabaseClient db, UUID tenant, UUID id, UUID lease) {
    return db.sql(
            "UPDATE taska.tenant_exports SET state='RUNNING',lease_id=:lease,attempts=attempts+1 "
                + "WHERE tenant_id=:t AND id=:id AND state IN ('QUEUED','RUNNING') RETURNING "
                + FIELDS)
        .bind("lease", lease)
        .bind("t", tenant)
        .bind("id", id)
        .fetch()
        .one()
        .map(TenantExports::job);
  }

  Mono<List<ExportProject>> current(Job job) {
    var c = job.identity();
    if (!job.actor().toString().equals(c.getActorUserId())
        || !job.tenant().toString().equals(c.getTenantId())
        || !"createTenantExport".equals(c.getAction())) return Mono.error(denied());
    // Re-query primary account/session/grant generations. This reference cannot sign an RPC.
    return authority
        .allowed(
            RequestContext.newBuilder().setContext(c).build(),
            TenantServiceGrpc.getCreateTenantExportMethod().getFullMethodName(),
            new RpcContextSecurity.Policy(true, true))
        .filter(Boolean.TRUE::equals)
        .switchIfEmpty(Mono.error(denied()))
        .flatMap(ok -> access(job.tenant(), c))
        .flatMap(a -> restrict(a, job));
  }

  private Mono<List<ExportProject>> restrict(Access a, Job job) {
    if (job.generation() != a.generation() || (job.administrator() && !a.administrator()))
      return Mono.error(denied());
    return sources
        .projects(a.tenant(), a.actor(), a.generation(), a.administrator())
        .map(
            all -> {
              var scope =
                  all.stream().filter(p -> job.scope().contains(uuid(p.getProjectId()))).toList();
              if (!scope.stream()
                  .map(p -> uuid(p.getProjectId()))
                  .collect(java.util.stream.Collectors.toSet())
                  .equals(job.scope())) throw denied();
              return scope;
            });
  }

  Mono<Export> create(CreateTenantExportRpcRequest q) {
    var tenant = uuid(q.getTenantId());
    var key = uuid(q.getMutation().getIdempotencyKey());
    boolean files = q.getPayload().getIncludeAttachments();
    if (q.getPayload().getFormat() != ExportRequest.FormatValue.FORMAT_JSON_ZIP
        || !q.getPayload().getUnknownFields().asMap().isEmpty()
        || q.getMutation().hasExpectedVersion())
      return Mono.error(fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
    return access(tenant, "createTenantExport")
        .flatMap(
            a ->
                tx.execute(db -> find(db, a, key, true))
                    .switchIfEmpty(
                        Mono.defer(
                            () -> {
                              if (!a.enabled())
                                return Mono.error(
                                    fail(DomainStatus.PERMISSION_DENIED, "CAPABILITY_DISABLED"));
                              return sources
                                  .projects(tenant, a.actor(), a.generation(), a.administrator())
                                  .flatMap(scope -> save(a, key, scope, files));
                            }))
                    .flatMap(
                        job -> {
                          if (files != job.files())
                            return Mono.error(
                                fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT"));
                          return restrict(a, job).thenReturn(job.response());
                        }));
  }

  private Mono<Job> save(Access a, UUID key, List<ExportProject> scope, boolean files) {
    var id = UUID.randomUUID();
    var ref = a.identity().toBuilder().clearAssertionId().clearIssuedAt().clearExpiresAt().build();
    return tx.execute(
        db ->
            db.sql(
                    """
                    WITH accepted AS (
                     INSERT INTO taska.tenant_exports(tenant_id,id,actor_id,operation_id,membership_version,tenant_admin,
                        include_attachments,scope_snapshot,actor_reference)
                     VALUES(:t,:id,:actor,:key,:version,:admin,:files,:projects,:reference)
                     ON CONFLICT(tenant_id,actor_id,operation_id) DO NOTHING RETURNING tenant_id,id
                    )
                    INSERT INTO taska.tenant_export_dispatch(tenant_id,id,due_at)
                      SELECT tenant_id,id,clock_timestamp() FROM accepted
                    """)
                .bind("t", a.tenant())
                .bind("id", id)
                .bind("actor", a.actor())
                .bind("key", key)
                .bind("version", a.generation())
                .bind("admin", a.administrator())
                .bind("files", files)
                .bind(
                    "projects",
                    scope.stream().map(p -> uuid(p.getProjectId())).toArray(UUID[]::new))
                .bind("reference", ref.toByteArray())
                .fetch()
                .rowsUpdated()
                .then(find(db, a, key, true)));
  }

  private Mono<Job> read(UUID t, UUID id, String action) {
    return access(t, action)
        .flatMap(
            a ->
                tx.execute(db -> find(db, a, id, false))
                    .switchIfEmpty(Mono.error(missing()))
                    .flatMap(job -> restrict(a, job).thenReturn(job)));
  }

  Mono<Export> get(GetTenantExportRpcRequest q) {
    return read(uuid(q.getTenantId()), uuid(q.getExportId()), "getTenantExport").map(Job::response);
  }

  Mono<byte[]> download(DownloadTenantExportRpcRequest q) {
    return read(uuid(q.getTenantId()), uuid(q.getExportId()), "downloadTenantExport")
        .flatMap(
            job ->
                tx.execute(
                    db ->
                        db.sql(
                                "SELECT archive,checksum FROM taska.tenant_exports WHERE id=:id AND"
                                    + " tenant_id=:t AND actor_id=:actor AND state='READY' AND"
                                    + " expires_at>clock_timestamp()")
                            .bind("id", job.id())
                            .bind("t", job.tenant())
                            .bind("actor", job.actor())
                            .fetch()
                            .one()
                            .switchIfEmpty(Mono.error(missing()))
                            .map(
                                row -> {
                                  byte[] data = binary(row.get("archive"));
                                  if (!java.security.MessageDigest.isEqual(
                                      binary(row.get("checksum")), checksum(data)))
                                    throw fail(DomainStatus.DATA_LOSS, "EXPORT_CORRUPT");
                                  return data;
                                })));
  }

  private static byte[] binary(Object value) {
    if (value instanceof byte[] data) return data;
    var buffer = ((java.nio.ByteBuffer) value).duplicate();
    byte[] data = new byte[buffer.remaining()];
    buffer.get(data);
    return data;
  }

  static byte[] checksum(byte[] data) {
    try {
      return java.security.MessageDigest.getInstance("SHA-256").digest(data);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
