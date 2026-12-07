package ru.taska.avatar;

import io.r2dbc.spi.Row;
import java.time.Instant;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.avatar.AvatarAdminAccess.Operator;
import ru.taska.entity.UserAvatar;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.UserAvatarRepository;

/** Все изменения указателя аватара сериализуются строкой аккаунта. */
@Component
public final class AvatarManifestStore {
    public record Intent(UUID id, UUID userId, String stagingKey, String objectKey, String contentType,
                         long expectedBytes, long generation, Instant putUntil, Instant expiresAt,
                         String stagingVersion, Instant confirmedAt) {}

    public record Cleanup(String key, String version, UUID leaseId) {}

    private final DatabaseClient db;
    private final TransactionalOperator transactions;
    private final UserAvatarRepository avatars;
    private final AvatarAdminAccess adminAccess;

    public AvatarManifestStore(DatabaseClient db, @Qualifier("transactionalOperator") TransactionalOperator transactions,
                               UserAvatarRepository avatars, AvatarAdminAccess adminAccess) {
        this.db = db;
        this.transactions = transactions;
        this.avatars = avatars;
        this.adminAccess = adminAccess;
    }

    Mono<Intent> reserve(UUID user, String mime, long size, Instant putUntil, Instant expires, Operator operator) {
        return Mono.defer(() -> {
            UUID id = UUID.randomUUID();
            String key = "global/users/" + user + "/avatars/" + id;
            var statement = db.sql("""
                    INSERT INTO taska.avatar_object_manifest
                        (id,user_id,staging_key,object_key,expected_bytes,content_type,generation,put_until,expires_at,
                         admin_actor_id,admin_session_id)
                    SELECT :id,:user,:staging,:key,:size,:mime,avatar_generation,:putUntil,:expires,:actor,:session
                    FROM taska.users WHERE id=:user AND status='ACTIVE'
                    RETURNING *
                    """).bind("id", id).bind("user", user).bind("staging", key + "/staging")
                    .bind("key", key + "/object").bind("mime", mime).bind("size", size)
                    .bind("putUntil", putUntil).bind("expires", expires);
            return bindOperator(statement, operator).map((r, m) -> intent(r)).one()
                    .switchIfEmpty(Mono.error(missing()));
        });
    }

    Mono<Intent> find(UUID user, String staging, Operator operator) {
        var statement = db.sql("""
                SELECT * FROM taska.avatar_object_manifest WHERE user_id=:user AND staging_key=:key
                AND admin_actor_id IS NOT DISTINCT FROM :actor AND admin_session_id IS NOT DISTINCT FROM :session
                """).bind("user", user).bind("key", staging);
        return bindOperator(statement, operator).map((r, m) -> intent(r)).one();
    }

    private static DatabaseClient.GenericExecuteSpec bindOperator(DatabaseClient.GenericExecuteSpec statement,
                                                                  Operator operator) {
        return operator == null ? statement.bindNull("actor", UUID.class).bindNull("session", UUID.class)
                : statement.bind("actor", operator.actorId()).bind("session", operator.sessionId());
    }

    /** Право копирования получает только запрос, сохранивший исходную версию первым. */
    public Mono<Boolean> pin(Intent intent, String version) {
        return db.sql("""
                UPDATE taska.avatar_object_manifest SET staging_version=:version
                WHERE id=:id AND staging_version IS NULL AND expires_at > clock_timestamp()
                """).bind("id", intent.id()).bind("version", version).fetch().rowsUpdated().map(n -> n == 1);
    }

    Mono<UserAvatar> publish(Intent upload, String version, String filename, long bytes, Operator operator) {
        return lock(upload.userId(), false)
                .flatMap(generation -> (operator == null ? Mono.<Void>empty() : adminAccess.requireCurrent(operator))
                        .then(Mono.defer(() -> find(upload.userId(), upload.stagingKey(), operator)))
                        .switchIfEmpty(Mono.error(missing()))
                        .flatMap(current -> {
                            if (current.confirmedAt() != null) return published(current);
                            if (generation != current.generation()
                                    || !upload.stagingVersion().equals(current.stagingVersion()))
                                return Mono.error(missing());
                            return accept(current)
                                    .then(retire(upload.userId()))
                                    .then(insert(upload, version, filename, bytes))
                                    .flatMap(avatar -> advance(upload.userId())
                                            .then(recordAdminChange(current, operator)).thenReturn(avatar));
                        }))
                .as(transactions::transactional);
    }

    private Mono<Void> recordAdminChange(Intent upload, Operator operator) {
        if (operator == null) return Mono.empty();
        return db.sql("""
                INSERT INTO taska.avatar_admin_audit(intent_id,actor_id,target_account_id,request_id)
                VALUES (:id,:actor,:target,:request)
                """).bind("id", upload.id()).bind("actor", operator.actorId())
                .bind("target", upload.userId()).bind("request", operator.requestId()).fetch().rowsUpdated().then();
    }

    public Mono<UserAvatar> published(Intent upload) {
        return avatars.findByUserId(upload.userId()).filter(a -> upload.id().equals(a.getId()))
                .switchIfEmpty(Mono.error(missing()));
    }

    public Mono<Void> delete(UUID user) {
        // Classic оставляет ранее открытую сессию действительной во время блокировки входа.
        return lock(user, true).then(retire(user)).then(advance(user)).as(transactions::transactional);
    }

    /** Истёкшие записи больше не подтверждаются. Очистка регистрируется в той же транзакции. */
    public Mono<Void> expire() {
        return db.sql("""
                WITH due AS (
                    SELECT m.id FROM taska.avatar_object_manifest m
                    WHERE m.expires_at <= clock_timestamp()-interval '1 minute'
                      AND (NOT m.staging_cleanup_queued OR NOT EXISTS (
                          SELECT FROM taska.user_avatars a WHERE a.id=m.id))
                    ORDER BY expires_at,id LIMIT 20 FOR UPDATE SKIP LOCKED
                ), expired AS (
                    DELETE FROM taska.avatar_object_manifest m USING due WHERE m.id=due.id
                    AND NOT EXISTS (SELECT FROM taska.user_avatars a WHERE a.id=m.id)
                    RETURNING m.staging_key,m.object_key,m.confirmed_at,m.staging_cleanup_queued
                ), active AS (
                    UPDATE taska.avatar_object_manifest m SET staging_cleanup_queued=true FROM due
                    WHERE m.id=due.id AND EXISTS (SELECT FROM taska.user_avatars a WHERE a.id=m.id)
                    RETURNING m.staging_key
                )
                INSERT INTO taska.avatar_object_cleanup (object_key,ready_at)
                SELECT staging_key,now() FROM expired WHERE NOT staging_cleanup_queued
                UNION ALL
                SELECT staging_key,now() FROM active
                UNION ALL
                SELECT object_key,now() FROM expired WHERE confirmed_at IS NULL
                ON CONFLICT (object_key) DO NOTHING
                """).fetch().rowsUpdated().then();
    }

    public Flux<Cleanup> claimCleanup(int limit) {
        UUID lease = UUID.randomUUID();
        return db.sql("""
                WITH due AS (
                    SELECT c.object_key FROM taska.avatar_object_cleanup c WHERE c.ready_at <= clock_timestamp()
                    AND NOT EXISTS (SELECT FROM taska.user_avatars a WHERE a.object_key=c.object_key)
                    ORDER BY c.ready_at,c.object_key LIMIT :limit FOR UPDATE OF c SKIP LOCKED
                )
                UPDATE taska.avatar_object_cleanup c
                SET lease_id=:lease,ready_at=clock_timestamp()+interval '2 minutes'
                FROM due WHERE c.object_key=due.object_key
                RETURNING c.object_key,c.object_version
                """).bind("limit", limit).bind("lease", lease)
                .map((r, m) -> new Cleanup(r.get("object_key", String.class), r.get("object_version", String.class), lease))
                .all();
    }

    public Mono<Void> complete(Cleanup task) {
        return db.sql("DELETE FROM taska.avatar_object_cleanup WHERE object_key=:key AND lease_id=:lease")
                .bind("key", task.key()).bind("lease", task.leaseId()).fetch().rowsUpdated().then();
    }

    private Mono<Long> lock(UUID user, boolean allowLoginLock) {
        return db.sql("""
                SELECT avatar_generation FROM taska.users
                WHERE id=:user AND (status='ACTIVE' OR (:allowLoginLock AND status='LOCKED')) FOR UPDATE
                """).bind("user", user).bind("allowLoginLock", allowLoginLock)
                .map((r, m) -> r.get("avatar_generation", Long.class)).one()
                .switchIfEmpty(Mono.error(missing()));
    }

    private Mono<Void> advance(UUID user) {
        return db.sql("UPDATE taska.users SET avatar_generation=avatar_generation+1 WHERE id=:user")
                .bind("user", user).fetch().rowsUpdated().then();
    }

    private Mono<Void> accept(Intent upload) {
        return db.sql("""
                UPDATE taska.avatar_object_manifest SET confirmed_at=clock_timestamp()
                WHERE id=:id AND confirmed_at IS NULL AND expires_at > clock_timestamp()
                """).bind("id", upload.id()).fetch().rowsUpdated()
                .flatMap(n -> n == 1 ? Mono.empty() : Mono.error(missing()));
    }

    private Mono<Void> retire(UUID user) {
        return db.sql("""
                WITH old AS (DELETE FROM taska.user_avatars WHERE user_id=:user RETURNING object_key,object_version)
                INSERT INTO taska.avatar_object_cleanup (object_key,object_version,ready_at)
                SELECT object_key,object_version,clock_timestamp() FROM old
                ON CONFLICT (object_key) DO NOTHING
                """).bind("user", user).fetch().rowsUpdated().then();
    }

    private Mono<UserAvatar> insert(Intent upload, String version, String filename, long bytes) {
        return db.sql("""
                INSERT INTO taska.user_avatars (id,user_id,object_key,object_version,file_name,content_type,size_bytes,created_at)
                VALUES (:id,:user,:key,:version,:filename,:mime,:size,clock_timestamp())
                RETURNING created_at
                """).bind("id", upload.id()).bind("user", upload.userId()).bind("key", upload.objectKey())
                .bind("version", version).bind("filename", filename).bind("mime", upload.contentType()).bind("size", bytes)
                .map((r, m) -> {
                    var avatar = new UserAvatar();
                    avatar.setId(upload.id());
                    avatar.setUserId(upload.userId());
                    avatar.setObjectKey(upload.objectKey());
                    avatar.setObjectVersion(version);
                    avatar.setFileName(filename);
                    avatar.setContentType(upload.contentType());
                    avatar.setSizeBytes(bytes);
                    avatar.setCreatedAt(r.get("created_at", Instant.class));
                    return avatar;
                }).one();
    }

    private static Intent intent(Row row) {
        return new Intent(row.get("id", UUID.class), row.get("user_id", UUID.class),
                row.get("staging_key", String.class), row.get("object_key", String.class),
                row.get("content_type", String.class), row.get("expected_bytes", Long.class),
                row.get("generation", Long.class), row.get("put_until", Instant.class),
                row.get("expires_at", Instant.class), row.get("staging_version", String.class),
                row.get("confirmed_at", Instant.class));
    }

    static DomainException missing() {
        return new DomainException(DomainStatus.NOT_FOUND, "Загрузка аватара недоступна");
    }
}
