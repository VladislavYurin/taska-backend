package ru.taska.issuestorage;

import action.GrpcActionContext;
import ru.taska.domain.ActionChannel;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

/** Only the channel from the authenticated gateway hop may reach public issue records. */
final class IssueActionChannel {
  private IssueActionChannel() {}

  static String from(VerifiedTenantContext verified) {
    var request = RpcContextBridge.details(verified);
    var header = request.getHeader();
    var action = GrpcActionContext.read(header);
    if (action.channel() == null) return null;
    // RpcContextSecurity binds issuer to the mTLS peer and signs the entire request context.
    var claims = request.getContext();
    boolean compatible =
        switch (claims.getCredentialKind()) {
          case CREDENTIAL_KIND_WEB_GLOBAL, CREDENTIAL_KIND_WEB_TENANT ->
              action.channel() == ActionChannel.UI;
          case CREDENTIAL_KIND_USER_PAT, CREDENTIAL_KIND_ADMIN_PAT ->
              action.channel() == ActionChannel.API_TOKEN || action.channel() == ActionChannel.MCP;
          case CREDENTIAL_KIND_USER_OAUTH, CREDENTIAL_KIND_ADMIN_OAUTH ->
              action.channel() == ActionChannel.MCP;
          default -> false;
        };
    if (!compatible
        || !"api-gateway".equals(claims.getIssuerService())
        || !"issue-service".equals(claims.getAudienceService())
        || !claims.getIssuerService().equals(header.getNodeId())
        || (action.tokenId() != null && !action.tokenId().toString().equals(claims.getCredentialId())))
      throw new DomainException(DomainStatus.PERMISSION_DENIED, "Invalid issue action attribution");
    return action.channel().name();
  }
}
