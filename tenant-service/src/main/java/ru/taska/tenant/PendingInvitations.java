package ru.taska.tenant;

import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;

/** Завершает приглашения и освобождает резервы под блокировкой компании. */
final class PendingInvitations {
  private static final String CLOSE = """
      WITH closed AS (
        UPDATE taska.tenant_invitations i SET state=CASE WHEN i.expires_at<=clock_timestamp()
            THEN 'EXPIRED' ELSE 'REVOKED' END,version=i.version+1
        WHERE i.tenant_id=:tenant AND i.state='PENDING'
          AND EXISTS (SELECT 1 FROM taska.quota_reservations seat
            WHERE seat.tenant_id=i.tenant_id AND seat.id=i.reservation_id
              AND seat.resource='SEAT' AND seat.resource_id=i.id AND seat.operation_id=i.id
              AND seat.state IN ('ACTIVE','EXPIRED','RELEASED'))
          AND %s
        RETURNING i.id,i.reservation_id,i.state
      ), released AS (
        UPDATE taska.quota_reservations r
        SET state=CASE WHEN c.state='EXPIRED' THEN 'EXPIRED' ELSE 'RELEASED' END,
            fence=r.fence+1,version=r.version+1,released_at=clock_timestamp()
        FROM closed c WHERE r.tenant_id=:tenant AND r.id=c.reservation_id
          AND r.resource='SEAT' AND r.resource_id=c.id AND r.state='ACTIVE'
      ), retired AS (
        UPDATE taska.invitation_private_dispatch d SET delivery_finished_at=clock_timestamp()
        FROM closed c WHERE d.tenant_id=:tenant AND d.invitation_id=c.id
          AND d.delivery_finished_at IS NULL
      )
      SELECT count(*) AS closed_count FROM closed
      """;

  private PendingInvitations() {}

  static Mono<Long> revoke(DatabaseClient db, UUID tenant, UUID invitation) {
    return count(db.sql(CLOSE.formatted("i.id=:target"))
        .bind("tenant", tenant).bind("target", invitation));
  }

  static Mono<Long> revokeForInviter(DatabaseClient db, UUID tenant, UUID inviter) {
    return count(db.sql(CLOSE.formatted("i.inviter_id=:target AND NOT i.administrative_inviter"))
        .bind("tenant", tenant).bind("target", inviter));
  }

  // Closing an account invalidates every invitation, including those issued without membership.
  static Mono<Long> revokeForClosedAccount(DatabaseClient db, UUID tenant, UUID inviter) {
    return count(db.sql(CLOSE.formatted(
            "i.inviter_id=:target AND taska.account_admission_closed(i.inviter_id)"))
        .bind("tenant", tenant).bind("target", inviter));
  }

  static Mono<Long> closeForAddress(DatabaseClient db, UUID tenant, String email) {
    return count(db.sql(CLOSE.formatted("i.email_canonical=:email AND " + unavailable()))
        .bind("tenant", tenant).bind("email", email));
  }

  static Mono<Long> reconcile(DatabaseClient db, UUID tenant, UUID invitation) {
    return count(db.sql(CLOSE.formatted("i.id=:target AND " + unavailable()))
        .bind("tenant", tenant).bind("target", invitation));
  }

  private static String unavailable() {
    return """
        (i.expires_at<=clock_timestamp()
            OR taska.account_admission_closed(i.inviter_id) OR (NOT i.administrative_inviter AND NOT EXISTS (
              SELECT 1 FROM taska.tenant_memberships m WHERE m.tenant_id=i.tenant_id
                AND m.user_id=i.inviter_id AND m.status='ACTIVE' AND m.role='TENANT_ADMIN'
                AND m.version=i.inviter_version)))
        """;
  }

  private static Mono<Long> count(DatabaseClient.GenericExecuteSpec query) {
    return query.map((row, metadata) -> row.get("closed_count", Long.class)).one();
  }
}
