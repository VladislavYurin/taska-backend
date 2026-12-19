package ru.taska.tenant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Set;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.Invitation.StateValue;
import ru.taska.api.b2b.v1.ListTenantInvitationsRpcRequest;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class TenantInvitationFilterTest {
  @Test
  void rejectsConflictingLegacyAndRepeatedFilters() {
    var request = ListTenantInvitationsRpcRequest.newBuilder()
        .setState(StateValue.STATE_PENDING)
        .addStates(StateValue.STATE_EXPIRED)
        .build();
    var error = assertThrows(DomainException.class, () -> TenantInvitations.invitationStates(request));
    assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
  }

  @Test
  void acceptsLegacyMarkerOnlyWithAValidRepeatedFilter() {
    var request = ListTenantInvitationsRpcRequest.newBuilder().setState(StateValue.STATE_UNSPECIFIED);
    assertThrows(DomainException.class, () -> TenantInvitations.invitationStates(request.build()));
    assertEquals(Set.of(StateValue.STATE_PENDING, StateValue.STATE_EXPIRED),
        TenantInvitations.invitationStates(
            request.addStates(StateValue.STATE_PENDING).addStates(StateValue.STATE_EXPIRED).build()));
  }
}
