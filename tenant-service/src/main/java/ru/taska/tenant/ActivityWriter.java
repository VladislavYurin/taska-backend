package ru.taska.tenant;

import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;

/** Append with the very same connection and transaction as the successful domain transition. */
final class ActivityWriter {
  private ActivityWriter() {}

  static Mono<Void> append(
      DatabaseClient db, UUID tenant, UUID actor, boolean admin, String kind, UUID target) {
    return db.sql(
            """
            INSERT INTO taska.tenant_activity(tenant_id,actor_id,administrative,kind,target_id)
              VALUES(:tenant,:actor,:admin,:kind,:target)
            """)
        .bind("tenant", tenant)
        .bind("actor", actor)
        .bind("admin", admin)
        .bind("kind", kind)
        .bind("target", target)
        .fetch()
        .rowsUpdated()
        .then();
  }

  static String membershipKind(String action, String status) {
    return switch (action) {
      case "setTenantMemberRole" -> "ROLE_CHANGED";
      case "setTenantMemberState" ->
          "ACTIVE".equals(status) ? "MEMBER_REACTIVATED" : "MEMBER_SUSPENDED";
      case "removeTenantMember" -> "MEMBER_REMOVED";
      case "leaveTenant" -> "MEMBER_LEFT";
      default -> throw new IllegalStateException("Unknown membership effect");
    };
  }
}
