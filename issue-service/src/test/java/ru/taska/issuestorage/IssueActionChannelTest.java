package ru.taska.issuestorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static ru.taska.security.tenant.IssueStorageTestContext.gateway;
import static ru.taska.security.tenant.IssueStorageTestContext.verified;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class IssueActionChannelTest {
  private final RequestContext mcp =
      gateway(UUID.randomUUID(), UUID.randomUUID(), "createIssue", "MCP", UUID.randomUUID());

  @Test
  void authenticatedHeaderMustAgreeWithCredentialAndRoute() {
    assertEquals("MCP", IssueActionChannel.from(verified(mcp)));
    var session = mcp.toBuilder();
    session.getContextBuilder().setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT);
    denied(session);
    var wrongNode = mcp.toBuilder();
    wrongNode.getHeaderBuilder().setNodeId("other-service");
    denied(wrongNode);
    var wrongService = mcp.toBuilder();
    wrongService.getContextBuilder().setAudienceService("project-service");
    denied(wrongService);
    var browser = mcp.toBuilder();
    browser.getHeaderBuilder().setActionChannel("UI").clearTokenId();
    denied(browser);
  }

  @Test
  void missingAttributionStaysAbsentAndPartialHeadersFail() {
    var old = mcp.toBuilder();
    old.getHeaderBuilder().clearActionChannel().clearTokenId();
    assertNull(IssueActionChannel.from(verified(old.build())));
    var missingToken = mcp.toBuilder();
    missingToken.getHeaderBuilder().clearTokenId();
    var error = assertThrows(DomainException.class,
        () -> IssueActionChannel.from(verified(missingToken.build())));
    assertEquals(DomainStatus.INVALID_ARGUMENT, error.getStatus());
  }

  private static void denied(RequestContext.Builder request) {
    var error = assertThrows(DomainException.class,
        () -> IssueActionChannel.from(verified(request.build())));
    assertEquals(DomainStatus.PERMISSION_DENIED, error.getStatus());
  }
}
