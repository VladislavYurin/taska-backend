package ru.taska.tenant;

import static ru.taska.tenant.TenantRegistryService.*;

import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.*;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.*;

final class TenantDeletions {
  private final TenantTransactionExecutor tx;
  private final TenantDeletionSources remote;
  private final RpcTrustBackend primary;

  TenantDeletions(
      TenantTransactionExecutor tx, TenantDeletionSources remote, RpcTrustBackend primary) {
    this.tx = tx;
    this.remote = remote;
    this.primary = primary;
  }

  private record Owner(UUID tenant, UUID user, String generation, VerifiedTenantContext verified) {}

  private record Decision(long version, String tenantName, Operation existing) {}

  private static DomainException invalid() {
    return fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  private static DomainException forbidden() {
    return fail(DomainStatus.PERMISSION_DENIED, "OWNER_REQUIRED");
  }

  private Mono<Owner> owner(UUID t, String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var claim = RpcContextBridge.details(c).getContext();
              if (!t.toString().equals(c.tenantId()))
                throw fail(DomainStatus.PERMISSION_DENIED, "TENANT_MISMATCH");
              if (claim.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT
                  || claim.hasAdministrativeScope()
                  || !claim.hasSessionId()
                  || c.actorId() == null
                  || !action.equals(c.action())
                  || !c.scopes().contains("write")
                  || !claim.hasMembershipGeneration())
                throw fail(DomainStatus.PERMISSION_DENIED, "SESSION_REQUIRED");
              return new Owner(t, uuid(c.actorId()), claim.getMembershipGeneration(), c);
            });
  }

  private Mono<Void> finance(UUID t) {
    return remote
        .financial(t)
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
        .doOnNext(
            e -> {
              if (!t.toString().equals(e.getTenantId()))
                throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
              for (var r : e.getRestrictionsList())
                if (Set.of(
                        RestrictionCode.RESTRICTION_CODE_PAYMENT_DISPUTE,
                        RestrictionCode.RESTRICTION_CODE_PENDING_FIRST_PAYMENT,
                        RestrictionCode.RESTRICTION_CODE_PLATFORM_BLOCK)
                    .contains(r)) throw fail(DomainStatus.PERMISSION_DENIED, "READ_ONLY");
            })
        .then();
  }

  private Mono<Decision> inspect(DatabaseClient db, Owner o, DeleteTenantRpcRequest q) {
    return TenantCreationLifecycle.lock(db, o.tenant())
        .flatMap(
            row -> {
              if (!o.user().equals(row.get("owner_id"))) return Mono.error(forbidden());
              long version = (Long) row.get("version");
              return db.sql(
                      """
                      SELECT EXISTS(SELECT 1 FROM taska.tenant_restrictions WHERE tenant_id=:t AND active
                         AND kind IN ('PLATFORM_BLOCK','FINANCIAL_DISPUTE')) AS blocked
                      FROM taska.tenant_memberships WHERE tenant_id=:t AND user_id=:u AND version::text=:g
                        AND role='TENANT_ADMIN' AND status='ACTIVE' FOR UPDATE
                      """)
                  .bind("t", o.tenant())
                  .bind("u", o.user())
                  .bind("g", o.generation())
                  .fetch()
                  .one()
                  .switchIfEmpty(Mono.error(forbidden()))
                  .flatMap(
                      member -> {
                        if (q != null
                            && !Objects.equals(row.get("name"), q.getPayload().getConfirmedName()))
                          return Mono.error(invalid());
                        if (q != null && "DELETING".equals(row.get("lifecycle")))
                          return replay(db, o, q);
                        if (!"ACTIVE".equals(row.get("lifecycle")))
                          return Mono.error(
                              fail(DomainStatus.FAILED_PRECONDITION, "INVALID_STATE"));
                        if (Boolean.TRUE.equals(member.get("blocked")))
                          return Mono.error(fail(DomainStatus.PERMISSION_DENIED, "READ_ONLY"));
                        if (q != null
                            && !Long.toString(version).equals(q.getMutation().getExpectedVersion()))
                          return Mono.error(
                              fail(DomainStatus.FAILED_PRECONDITION, "VERSION_CONFLICT"));
                        return Mono.just(new Decision(version, (String) row.get("name"), null));
                      });
            });
  }

  private Mono<Decision> replay(DatabaseClient db, Owner o, DeleteTenantRpcRequest q) {
    return db.sql(
            "SELECT * FROM taska.tenant_deletions WHERE tenant_id=:t AND actor_id=:u AND "
                + "request_key=:key AND challenge_id=:c AND accepted_version::text=:v")
        .bind("t", o.tenant())
        .bind("u", o.user())
        .bind("key", uuid(q.getMutation().getIdempotencyKey()))
        .bind("c", uuid(q.getPayload().getChallengeId()))
        .bind("v", q.getMutation().getExpectedVersion())
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT")))
        .map(row -> new Decision((Long) row.get("accepted_version"), null, view(row)));
  }

  Mono<ConfirmationChallenge> start(CreateTenantDeletionChallengeRpcRequest q) {
    var tenant = uuid(q.getTenantId());
    var key = uuid(q.getMutation().getIdempotencyKey());
    String channel =
        switch (q.getPayload().getChannel()) {
          case CHANNEL_EMAIL -> "EMAIL";
          case CHANNEL_TELEGRAM -> "TELEGRAM";
          default -> throw invalid();
        };
    return owner(tenant, "createTenantDeletionChallenge")
        .flatMap(
            o ->
                tx.execute(db -> inspect(db, o, null))
                    .flatMap(
                        d ->
                            finance(tenant)
                                .then(
                                    Mono.defer(
                                        () ->
                                            remote.start(
                                                tenant,
                                                TenantConfirmationRequest.newBuilder()
                                                    .setActorId(o.user().toString())
                                                    .setTenantVersion(d.version())
                                                    .setChannel(channel)
                                                    .setOperationKey(key.toString())
                                                    .setTenantName(d.tenantName())
                                                    .build())))));
  }

  Mono<Operation> delete(DeleteTenantRpcRequest q) {
    UUID t = uuid(q.getTenantId()), key = uuid(q.getMutation().getIdempotencyKey());
    var p = q.getPayload();
    if (!p.getConfirmed()
        || !p.getCode().matches("[0-9]{8}")
        || p.getConfirmedName().isBlank()
        || !q.getMutation().hasExpectedVersion()
        || !p.getUnknownFields().asMap().isEmpty()) throw invalid();
    UUID challenge = uuid(p.getChallengeId());
    return owner(t, "deleteTenant")
        .flatMap(
            o ->
                tx.execute(db -> inspect(db, o, q))
                    .flatMap(
                        d -> {
                          var proof =
                              TenantConfirmationRequest.newBuilder()
                                  .setActorId(o.user().toString())
                                  .setOperationKey(key.toString())
                                  .setTenantVersion(d.version())
                                  .setChallengeId(challenge.toString())
                                  .setCode(p.getCode())
                                  .build();
                          // A lost auth reply is retried only for the identical challenge, actor,
                          // OTP and operation key.
                          return (d.existing() == null ? finance(t) : Mono.<Void>empty())
                              .then(Mono.defer(() -> remote.consume(t, proof)))
                              .filter(Boolean.TRUE::equals)
                              .switchIfEmpty(
                                  Mono.error(
                                      fail(
                                          DomainStatus.FAILED_PRECONDITION,
                                          "CONFIRMATION_EXPIRED")))
                              .flatMap(
                                  ok -> {
                                    if (d.existing() != null) return Mono.just(d.existing());
                                    return primary
                                        .allowed(
                                            RpcContextBridge.details(o.verified()),
                                            TenantServiceGrpc.getDeleteTenantMethod()
                                                .getFullMethodName(),
                                            new RpcContextSecurity.Policy(true, true))
                                        .filter(Boolean.TRUE::equals)
                                        .switchIfEmpty(Mono.error(forbidden()))
                                        .then(
                                            tx.execute(
                                                db ->
                                                    inspect(db, o, q)
                                                        .flatMap(
                                                            last ->
                                                                last.existing() == null
                                                                    ? accept(
                                                                        db,
                                                                        o,
                                                                        key,
                                                                        challenge,
                                                                        last.version())
                                                                    : Mono.just(last.existing()))));
                                  });
                        }));
  }

  private Mono<Operation> accept(
      DatabaseClient db, Owner o, UUID key, UUID challenge, long version) {
    var id = UUID.randomUUID();
    return db.sql(
            """
            UPDATE taska.tenants SET lifecycle='DELETING',version=version+1,restriction_version=restriction_version+1,
              updated_at=clock_timestamp() WHERE id=:t AND owner_id=:actor AND version=:v AND lifecycle='ACTIVE'
            RETURNING id
            """)
        .bind("t", o.tenant())
        .bind("actor", o.user())
        .bind("v", version)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "VERSION_CONFLICT")))
        .flatMap(
            ignore ->
                db.sql(
                        """
                        INSERT INTO taska.tenant_deletions(tenant_id,id,actor_id,request_key,challenge_id,accepted_version)
                        VALUES(:t,:id,:u,:key,:challenge,:v) RETURNING *
                        """)
                    .bind("t", o.tenant())
                    .bind("id", id)
                    .bind("u", o.user())
                    .bind("key", key)
                    .bind("challenge", challenge)
                    .bind("v", version)
                    .fetch()
                    .one())
        .flatMap(
            row ->
                db.sql("INSERT INTO taska.tenant_deletion_dispatch(tenant_id,id) VALUES(:t,:id)")
                    .bind("t", o.tenant())
                    .bind("id", id)
                    .fetch()
                    .rowsUpdated()
                    .thenReturn(view(row)));
  }

  static Operation view(Map<String, Object> row) {
    return TenantProvisioning.view(row).toBuilder().setType("DELETE_TENANT").build();
  }
}
