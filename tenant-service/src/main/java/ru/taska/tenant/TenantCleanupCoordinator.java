package ru.taska.tenant;

import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.*;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.TenantCleanupOwner;

/** A single increasing prefix of receipts. No database lock is held over a domain RPC. */
final class TenantCleanupCoordinator {
  static final List<String> DOMAINS =
      List.of(
          "auth-service",
          "project-service",
          "issue-service",
          "workflow-service",
          "notification-service",
          "tenant-service");

  interface Owners {
    Mono<Boolean> clean(String owner, UUID tenant, UUID operation);
  }

  private final TenantTransactionExecutor tx;
  private final Owners owners;
  private final FreeEligibilityLedger free;
  private final SeatQuotaStore seats;

  TenantCleanupCoordinator(
      TenantTransactionExecutor tx,
      SeatQuotaStore seats,
      FreeEligibilityLedger free,
      Owners owners) {
    this.free = free;
    this.tx = tx;
    this.seats = seats;
    this.owners = owners;
  }

  static Owners clients(ManagedDomainReads reads) {
    return (owner, t, id) ->
        reads
            .service(
                "TENANT_CLEANUP",
                owner,
                TenantCleanupGrpc.getCleanMethod().getFullMethodName(),
                "cleanTenantDomain",
                t,
                Set.of("tenant:close"),
                true,
                c ->
                    TenantCleanupRequest.newBuilder()
                        .setContext(c)
                        .setOwner(owner)
                        .setOperationId(id.toString())
                        .build(),
                (query, auth) ->
                    ReactorTenantCleanupGrpc.newReactorStub(reads.channel(owner))
                        .withInterceptors(auth)
                        .clean(query))
            .filter(
                r ->
                    owner.equals(r.getOwner())
                        && t.toString().equals(r.getTenantId())
                        && id.toString().equals(r.getOperationId()))
            .switchIfEmpty(Mono.error(TenantCleanupOwner.denied()))
            .map(TenantCleanupReceipt::getComplete);
  }

  private record Step(UUID actor, String domain) {}

  private Mono<Step> next(DatabaseClient db, UUID t, UUID id) {
    // Serialize the decision and the receipt with guard_retention_hold in the same DB.
    return db.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))")
        .bind("key", t.toString())
        .fetch()
        .all()
        .then()
        .then(
            db.sql(
                    """
                    SELECT d.actor_id, (SELECT count(*) FROM taska.tenant_deletion_steps s
                      WHERE s.tenant_id=d.tenant_id AND s.operation_id=d.id) AS completed
                    FROM taska.tenant_deletions d JOIN taska.tenants t ON t.id=d.tenant_id
                    WHERE d.tenant_id=:t AND d.id=:id AND t.lifecycle='DELETING' AND d.state IN ('ACCEPTED','RUNNING')
                      AND (NOT EXISTS (SELECT FROM taska.tenant_deletion_steps s WHERE s.tenant_id=d.tenant_id
                             AND s.operation_id=d.id AND s.domain='auth-service')
                        OR (d.billing_stopped AND NOT d.pending_finance AND d.state='RUNNING'
                          AND NOT EXISTS (SELECT FROM taska.retention_holds h WHERE h.subject_kind='TENANT'
                               AND h.subject_id=d.tenant_id AND h.state='ACTIVE')))
                    """)
                .bind("t", t)
                .bind("id", id)
                .map(
                    (r, m) ->
                        new Step(
                            r.get("actor_id", UUID.class),
                            DOMAINS.get(Math.toIntExact(r.get("completed", Long.class)))))
                .one());
  }

  Mono<Void> revokeAccess(UUID t, UUID id) {
    return tx.execute(db -> next(db, t, id))
        .filter(step -> "auth-service".equals(step.domain))
        .flatMap(step -> perform(t, id, step))
        .then();
  }

  Mono<UUID> proof(UUID t, UUID id, String owner) {
    return tx.execute(db -> next(db, t, id))
        .filter(s -> s.domain.equals(owner) && !"tenant-service".equals(owner))
        .map(Step::actor)
        .switchIfEmpty(Mono.error(TenantCleanupOwner.denied()));
  }

  Mono<Void> advance(UUID t, UUID id) {
    return Flux.range(0, DOMAINS.size())
        .concatMap(
            i ->
                tx.execute(db -> next(db, t, id))
                    .flatMap(step -> perform(t, id, step))
                    .defaultIfEmpty(false),
            1)
        .takeUntil(more -> !more)
        .then();
  }

  private Mono<Boolean> perform(UUID t, UUID id, Step step) {
    boolean last = "tenant-service".equals(step.domain);
    Mono<FreeEligibilityLedger.TenantMinimization> action =
        last
            ? free.prepareTenantMinimization(t, id)
            : owners
                .clean(step.domain, t, id)
                .filter(Boolean::booleanValue)
                .map(done -> db -> Mono.empty());
    return action.flatMap(
        minimize ->
            tx.execute(
                db ->
                    TenantCreationLifecycle.lock(db, t)
                        .then(next(db, t, id))
                        .filter(step::equals)
                        .flatMap(
                            verified ->
                                db.sql(
                                        """
                                        INSERT INTO taska.tenant_deletion_steps(tenant_id,operation_id,domain)
                                        VALUES(:tenant,:operation,:domain) ON CONFLICT DO NOTHING
                                        """)
                                    .bind("tenant", t)
                                    .bind("operation", id)
                                    .bind("domain", verified.domain)
                                    .fetch()
                                    .rowsUpdated()
                                    .filter(n -> n == 1))
                        .flatMap(
                            n ->
                                last
                                    ? minimize.apply(db).then(finish(db, t, id)).thenReturn(false)
                                    : Mono.just(true))));
  }

  private Mono<Void> finish(DatabaseClient db, UUID t, UUID id) {
    return db.sql(
            "SELECT id FROM taska.tenant_invitations WHERE tenant_id=:t AND state='PENDING' FOR"
                + " UPDATE")
        .bind("t", t)
        .map((r, m) -> r.get("id", UUID.class))
        .all()
        .collectList()
        .flatMapMany(Flux::fromIterable)
        .concatMap(
            inv ->
                PendingInvitations.revoke(db, t, inv)
                    .filter(n -> n == 1)
                    .switchIfEmpty(Mono.error(TenantCleanupOwner.denied())))
        .then(
            db.sql("DELETE FROM taska.tenant_invitations WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql("DELETE FROM taska.tenant_exports WHERE tenant_id=:t")
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(
            db.sql(
                    """
                    UPDATE taska.tenant_memberships SET status='REMOVED',version=version+1,removed_at=clock_timestamp()
                    WHERE tenant_id=:t AND status<>'REMOVED'
                    """)
                .bind("t", t)
                .fetch()
                .rowsUpdated())
        .then(seats.reconcileMemberships(db, t))
        .then(
            db.sql(
                    """
                    UPDATE taska.tenants SET lifecycle='DELETED',name='Deleted tenant',version=version+1,
                        membership_version=membership_version+1,deleted_at=clock_timestamp(),updated_at=clock_timestamp()
                    WHERE id=:t AND lifecycle='DELETING'
                      AND NOT EXISTS (SELECT FROM taska.quota_counters WHERE tenant_id=:t AND (used<>0 OR reserved<>0))
                      AND NOT EXISTS (SELECT FROM taska.quota_reservations WHERE tenant_id=:t AND state='ACTIVE')
                      AND NOT EXISTS (SELECT FROM taska.retention_holds WHERE subject_kind='TENANT' AND subject_id=:t AND state='ACTIVE')
                      AND (SELECT count(*) FROM taska.tenant_deletion_steps s WHERE s.tenant_id=:t AND s.operation_id=:op)=6
                    """)
                .bind("op", id)
                .bind("t", t)
                .fetch()
                .rowsUpdated()
                .filter(n -> n == 1)
                .switchIfEmpty(Mono.error(TenantCleanupOwner.denied())))
        .then(
            db.sql(
                    """
                    UPDATE taska.tenant_deletions SET state='SUCCEEDED',updated_at=clock_timestamp()
                    WHERE tenant_id=:t AND id=:id AND state='RUNNING'
                    """)
                .bind("t", t)
                .bind("id", id)
                .fetch()
                .rowsUpdated()
                .filter(n -> n == 1)
                .switchIfEmpty(Mono.error(TenantCleanupOwner.denied())))
        .then(
            db.sql("DELETE FROM taska.tenant_deletion_dispatch WHERE tenant_id=:t AND id=:id")
                .bind("t", t)
                .bind("id", id)
                .fetch()
                .rowsUpdated())
        .then();
  }
}
