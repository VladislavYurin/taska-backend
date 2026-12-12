package ru.taska.repository;

import java.util.Collection;
import java.util.UUID;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.Modifying;
import org.springframework.data.repository.query.Param;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import ru.taska.domain.GlobalRole;
import ru.taska.dto.UserDetailsDto;
import ru.taska.entity.User;
import ru.taska.entity.UserStatus;

@Repository
public interface UserRepository extends ReactiveCrudRepository<User, UUID> {

    @Query("SELECT * FROM taska.users WHERE lower(btrim(email)) = lower(btrim(:email))")
    Mono<User> findByEmail(String email);

    @Modifying
    @Query("""
            UPDATE taska.users u SET free_verified_contact_version=u.contact_version
              FROM taska.invite_tokens t
             WHERE u.id=:userId AND t.user_id=u.id AND t.token_hash=:tokenHash AND t.used_at IS NOT NULL
               AND t.free_issued_contact_version=u.contact_version AND u.global_role='USER'
               AND u.created_via='SIGNUP' AND u.status='ACTIVE' AND u.account_deleted_at IS NULL
            """)
    Mono<Integer> confirmFreeSignup(UUID userId, String tokenHash);


    @Query("SELECT * FROM taska.users WHERE lower(btrim(email)) = :email FOR UPDATE")
    Mono<User> findByCanonicalEmailForUpdate(String email);

    @Query("SELECT * FROM taska.users WHERE id = :id FOR UPDATE")
    Mono<User> findByIdForUpdate(UUID id);

    @Modifying
    @Query("UPDATE taska.users SET auth_version=auth_version+1 WHERE id=:id")
    Mono<Integer> incrementAuthVersion(UUID id);

    @Query("""
        SELECT u.id AS user_id, u.display_name, u.email,
               a.id AS avatar_id, a.user_id AS avatar_user_id, a.object_key AS avatar_object_key,
               a.object_version AS avatar_object_version,
               a.file_name AS avatar_file_name, a.content_type AS avatar_content_type,
               a.size_bytes AS avatar_size_bytes, a.created_at AS avatar_created_at
          FROM taska.users u LEFT JOIN taska.user_avatars a ON a.user_id = u.id
         WHERE u.status IN ('ACTIVE', 'INVITED', 'LOCKED')
           AND NOT (u.status='INVITED' AND u.created_via='SIGNUP')
           AND (lower(u.display_name) LIKE :pattern ESCAPE '!' OR lower(u.email) LIKE :pattern ESCAPE '!')
         ORDER BY lower(u.display_name), lower(u.email), u.id
         LIMIT :limit OFFSET :offset
        """)
    Flux<UserDetailsDto> searchDirectory(String pattern, int limit, long offset);

    @Query("""
        UPDATE taska.users
           SET updated_at=CASE WHEN display_name IS DISTINCT FROM :displayName THEN now() ELSE updated_at END,
               display_name=:displayName
         WHERE id=:id
         RETURNING *
        """)
    Mono<User> updateDisplayName(UUID id, String displayName);

    Mono<Boolean> existsByEmail(String email);

    Mono<Boolean> existsByGlobalRole(GlobalRole role);

    // Share the canonical email lock used by signup and invitations.
    @Query("SELECT TRUE FROM pg_advisory_xact_lock(hashtextextended(:email, 0))")
    Mono<Boolean> lockBootstrapEmail(String email);


    Mono<Long> countByGlobalRoleAndStatus(GlobalRole globalRole, UserStatus status);

    @Query("""
        SELECT 
            u.id AS user_id, 
            u.display_name AS display_name, 
            u.email AS email, 
            a.id AS avatar_id,
            a.user_id AS avatar_user_id,
            a.object_key AS avatar_object_key,
               a.object_version AS avatar_object_version,
            a.file_name AS avatar_file_name,
            a.content_type AS avatar_content_type,
            a.size_bytes AS avatar_size_bytes,
            a.created_at AS avatar_created_at
        FROM taska.users u
        LEFT JOIN taska.user_avatars a ON u.id = a.user_id
        WHERE u.id IN (:userIds)
          AND NOT (u.status='INVITED' AND u.created_via='SIGNUP')
        ORDER BY u.id ASC
    """)
    Flux<UserDetailsDto> findUsersWithAvatars(@Param("userIds") Collection<UUID> userIds);

    /**
     * Атомарно снимает LOCKED, если окно lockedUntil истекло.
     * <p>Условие WHERE проверяется под row-lock'ом самого UPDATE, поэтому
     * параллельные вызовы безопасны: второй вернёт Empty.</p>
     *
     * @param userId id пользователя
     * @return {@link User} обновлённого пользователя, либо {@code Empty}, если локаут не был активен
     */
    @Query("""
    UPDATE taska.users
       SET status = 'ACTIVE',
           locked_until = NULL,
           updated_at = now()
     WHERE id = :userId
       AND status = 'LOCKED'
       AND (locked_until IS NULL OR locked_until < now())
    RETURNING *
""")
    Mono<User> unlockIfExpired(@Param("userId") UUID userId);
}
