package ru.taska.tenant;

import java.util.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.exception.DomainStatus;

/** These locks must precede every tenant lock in a membership/owner admission writer. */
final class AccountAdmission {
  private AccountAdmission() {}

  static Mono<Void> lock(DatabaseClient db, UUID... users) {
    return db.sql("SELECT taska.lock_account_admission(:users,false)")
        .bind("users", users)
        .fetch()
        .one()
        .then();
  }

  static Mono<Void> open(DatabaseClient db, UUID user) {
    return db.sql("SELECT taska.account_admission_closed(:user) AS closed")
        .bind("user", user)
        .map((r, m) -> r.get("closed", Boolean.class))
        .one()
        .flatMap(
            closed ->
                closed
                    ? Mono.error(
                        TenantRegistryService.fail(DomainStatus.ABORTED, "ACCOUNT_DELETING"))
                    : Mono.empty());
  }
}
