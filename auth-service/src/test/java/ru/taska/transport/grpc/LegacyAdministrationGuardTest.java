package ru.taska.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class LegacyAdministrationGuardTest {
  @Test
  void oldBlockAndUnblockCannotBypassNativeChecks() {
    var legacy = new AdminUserManagementGrpcService(null, null, null);
    ReflectionTestUtils.setField(legacy, "versionedAdministration", true);
    for (var call :
        java.util.List.of(legacy.blockUser(Mono.empty()), legacy.unblockUser(Mono.empty()))) {
      StepVerifier.create(call)
          .expectErrorSatisfies(
              ex -> {
                assertThat(ex).isInstanceOf(DomainException.class);
                assertThat(((DomainException) ex).getStatus())
                    .isEqualTo(DomainStatus.PERMISSION_DENIED);
              })
          .verify();
    }
  }
}
