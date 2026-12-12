package ru.taska.security.account;

import static ru.taska.exception.DomainStatus.*;
import static ru.taska.security.account.GlobalAccountStore.*;

import java.security.MessageDigest;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;

@Component
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
final class AdministrativeDeletion {
  private final DatabaseClient db;
  private final TransactionalOperator tx;
  private final GlobalAccountStore accounts;
  private final AccountDeletionDependencies remote;
  private final AtomicBoolean recovering = new AtomicBoolean();

  AdministrativeDeletion(
      DatabaseClient db,
      @org.springframework.beans.factory.annotation.Qualifier("transactionalOperator")
          TransactionalOperator tx,
      GlobalAccountStore accounts,
      AccountDeletionDependencies remote) {
    this.db = db;
    this.tx = tx;
    this.accounts = accounts;
    this.remote = remote;
  }

  private record Intent(UUID id, UUID target, boolean applied) {}

  private record Command(Actor actor, UUID target, long version, UUID key, byte[] hash) {}

  Mono<Operation> delete(TrustedTenantContext claims, AdminDeleteAccountRpcRequest request) {
    return Mono.defer(
        () -> {
          Actor operator = actor(claims, "adminDeleteAccount");
          UUID target = uuid(request.getUserId());
          var body = request.getPayload();
          var mutation = request.getMutation();
          if (!request.getUnknownFields().asMap().isEmpty()
              || !body.getUnknownFields().asMap().isEmpty()
              || !mutation.getUnknownFields().asMap().isEmpty()
              || !body.getConfirmed()
              || body.getReason().isBlank()
              || body.getReason().length() > 1000
              || body.getReason().indexOf(0) >= 0
              || !body.getExpectedAccountVersion().equals(mutation.getExpectedVersion()))
            throw error(INVALID_ARGUMENT, "VALIDATION_FAILED");
          long expected = version(body.getExpectedAccountVersion());
          var command =
              new Command(
                  operator,
                  target,
                  expected,
                  uuid(mutation.getIdempotencyKey()),
                  digest(target, body, expected));
          return tx.transactional(
                  accounts
                      .lock(operator, target, true)
                      .then(receipt(command))
                      .switchIfEmpty(Mono.defer(() -> check(command).then(prepare(command, body)))))
              .flatMap(intent -> intent.applied() ? result(intent.id()) : confirm(command, intent));
        });
  }

  private Mono<Intent> receipt(Command c) {
    return db.sql(
            """
            SELECT id,target_id,state,request_hash FROM taska.administrative_deletions
            WHERE actor_id=:a AND idempotency_key=:key FOR UPDATE
            """)
        .bind("a", c.actor().id())
        .bind("key", c.key())
        .map(
            (row, metadata) -> {
              if (!MessageDigest.isEqual(c.hash(), row.get("request_hash", byte[].class)))
                throw error(ABORTED, "IDEMPOTENCY_CONFLICT");
              boolean applied =
                  switch ((String) row.get("state")) {
                    case "APPLIED" -> true;
                    case "PREPARING" -> false;
                    default -> throw error(ABORTED, "INVALID_STATE");
                  };
              return new Intent(
                  row.get("id", UUID.class), row.get("target_id", UUID.class), applied);
            })
        .one();
  }

  private Mono<Void> check(Command c) {
    return accounts
        .current(c.target())
        .flatMap(
            before -> {
              if (Long.parseLong(before.getVersion()) != c.version())
                throw error(ABORTED, "VERSION_CONFLICT");
              if (before.getState() == AdminAccount.StateValue.STATE_DELETED)
                throw error(ABORTED, "ACCOUNT_DELETING");
              return accounts
                  .protectLastAdmin(c.target(), before)
                  .then(
                      db.sql(
                              """
                              SELECT id FROM taska.account_deletion_operations WHERE user_id=:t AND state NOT IN ('FAILED','COMPLETED')
                              """)
                          .bind("t", c.target())
                          .fetch()
                          .first()
                          .flatMap(row -> Mono.error(error(ABORTED, "ACCOUNT_DELETING"))))
                  .then();
            });
  }

  private Mono<Intent> prepare(Command c, AdminDeleteAccountRequest body) {
    UUID id = UUID.randomUUID();
    return db.sql(
            """
            INSERT INTO taska.administrative_deletions(id,actor_id,credential_id,target_id,expected_version,
                reason,idempotency_key,request_hash,state)
            VALUES(:o,:a,:credential,:t,:v,:reason,:key,:hash,'PREPARING')
            """)
        .bind("o", id)
        .bind("a", c.actor().id())
        .bind("credential", c.actor().credential())
        .bind("t", c.target())
        .bind("v", c.version())
        .bind("reason", body.getReason())
        .bind("key", c.key())
        .bind("hash", c.hash())
        .then()
        .thenReturn(new Intent(id, c.target(), false));
  }

  private Mono<Operation> confirm(Command c, Intent intent) {
    return remote
        .close(intent.target(), intent.id())
        .switchIfEmpty(Mono.error(error(UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")))
        .map(AccountDeletionStore::object)
        .flatMap(
            snapshot -> {
              AccountDeletionStore.allowed(snapshot);
              return tx.transactional(
                  accounts
                      .lock(c.actor(), c.target(), true)
                      .then(receipt(c))
                      .switchIfEmpty(Mono.error(error(ABORTED, "INVALID_STATE")))
                      .flatMap(
                          locked ->
                              locked.applied()
                                  ? result(locked.id())
                                  : check(c).then(commit(c, locked, snapshot))));
            })
        .onErrorResume(
            DomainException.class,
            failure ->
                cancel(intent).onErrorResume(ignored -> Mono.empty()).then(Mono.error(failure)));
  }

  private Mono<Operation> commit(Command c, Intent intent, Map<String, Object> snapshot) {
    long fence = version(String.valueOf(snapshot.get("offboardingFence")));
    long revision = version(String.valueOf(snapshot.get("offboardingVersion")));
    return db.sql(
            """
            UPDATE taska.users SET status='BLOCKED',account_deleted_at=now(),updated_at=now(),auth_version=auth_version+1
            WHERE id=:t AND account_version=:v AND account_deleted_at IS NULL
            """)
        .bind("t", c.target())
        .bind("v", c.version())
        .fetch()
        .rowsUpdated()
        .flatMap(
            n ->
                n == 1
                    ? accounts.revoke(c.target())
                    : Mono.<Void>error(error(ABORTED, "VERSION_CONFLICT")))
        .then(
            db.sql(
                    """
                    INSERT INTO taska.account_deletion_operations(id,user_id,administrative_id,state,membership_snapshot_version,
                      steps,key_id,created_at,updated_at,access_closed_at,proof_expires_at)
                    VALUES(:id,:t,:id,'REMOVING_MEMBERSHIPS',:v,jsonb_build_object('admission','CLOSED',
                      'access','CLOSED','credentials','REVOKED','cleanup','PENDING','offboardingFence',:f::text,
                      'offboardingVersion',:v::text),'ADMIN',now(),now(),now(),now())
                    """)
                .bind("id", intent.id())
                .bind("t", c.target())
                .bind("f", fence)
                .bind("v", revision)
                .then())
        .then(
            db.sql(
                    """
                    UPDATE taska.administrative_deletions SET state='APPLIED',credential_id=:cred,updated_at=now()
                    WHERE id=:id AND state='PREPARING'
                    """)
                .bind("id", intent.id())
                .bind("cred", c.actor().credential())
                .then())
        .then(result(intent.id()));
  }

  private Mono<Operation> result(UUID id) {
    return db.sql(
            "SELECT * FROM taska.account_deletion_operations WHERE id=:o AND administrative_id=:o")
        .bind("o", id)
        .fetch()
        .one()
        .map(AccountDeletionStore::operationView)
        .switchIfEmpty(Mono.error(error(UNAVAILABLE, "DEPENDENCY_UNAVAILABLE")));
  }

  private Mono<Void> cancel(Intent intent) {
    return db.sql(
            """
            UPDATE taska.administrative_deletions SET state='RELEASING',updated_at=now()
            WHERE id=:id AND state IN ('PREPARING','RELEASING')
            """)
        .bind("id", intent.id())
        .fetch()
        .rowsUpdated()
        .flatMap(
            n -> {
              if (n != 1) return Mono.empty();
              return Mono.defer(() -> remote.release(intent.target(), intent.id()))
                  .then(
                      db.sql(
                              """
                              UPDATE taska.administrative_deletions SET state='CANCELLED',updated_at=now()
                              WHERE id=:id AND state='RELEASING'
                              """)
                          .bind("id", intent.id())
                          .then());
            });
  }

  // Never apply an interrupted request using cached authority. Abandon only its own fence.
  Mono<Void> recover() {
    return db.sql(
            """
            SELECT id,target_id FROM taska.administrative_deletions
            WHERE state='RELEASING' OR (state='PREPARING' AND updated_at<now()-interval '2 minutes')
            ORDER BY updated_at,id LIMIT 16
            """)
        .fetch()
        .all()
        .collectList()
        .flatMapMany(reactor.core.publisher.Flux::fromIterable)
        .concatMap(
            row ->
                cancel(new Intent((UUID) row.get("id"), (UUID) row.get("target_id"), false))
                    .onErrorResume(ignored -> Mono.empty()))
        .then();
  }

  @Scheduled(fixedDelay = 60000)
  public void expire() {
    if (!recovering.compareAndSet(false, true)) return;
    recover()
        .timeout(Duration.ofSeconds(45))
        .doFinally(ignored -> recovering.set(false))
        .subscribe(
            ignored -> {},
            failure ->
                org.slf4j.LoggerFactory.getLogger(AdministrativeDeletion.class)
                    .warn("Administrative cleanup retry pending"));
  }
}
