package ru.taska.security.account;

import java.util.UUID;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;

/** Primary calls; none may be made inside an auth SQL transaction. */
public interface AccountDeletionDependencies {
  Mono<String> prerequisites(UUID user);

  Mono<String> close(UUID user, UUID operation);

  Mono<Void> release(UUID user, UUID operation);

  default Mono<AccountCleanupResult> advance(UUID user, UUID operation, UUID acknowledged) {
    return Mono.error(EmailChangeStore.error("DEPENDENCY_UNAVAILABLE"));
  }

  default Mono<Void> clearAssignments(UUID user, UUID operation, UUID tenant) {
    return Mono.error(EmailChangeStore.error("DEPENDENCY_UNAVAILABLE"));
  }

  Mono<AccountDeletionChannels> channels(UUID user);
}
