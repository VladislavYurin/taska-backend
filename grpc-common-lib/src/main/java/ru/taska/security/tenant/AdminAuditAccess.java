package ru.taska.security.tenant;

import java.util.Set;
import ru.taska.api.b2b.v1.TrustedTenantContext;

/** Platform-only journal. Outbox mutation has a separate, exact target and level. */
public final class AdminAuditAccess {
  private AdminAuditAccess() {}

  public static final String LIST = "ru.taska.admin.v1.AdminService/ListAuditEntries";
  public static final String RETRY = "ru.taska.admin.v1.AdminService/RetryOutboxEvent";

  public static boolean registered(String rpc) {
    return LIST.equals(rpc) || RETRY.equals(rpc);
  }

  public static boolean permits(TrustedTenantContext c, String rpc, boolean mutation) {
    if (!"api-gateway".equals(c.getIssuerService()) || !"admin-service".equals(c.getAudienceService()))
      return false;
    if (LIST.equals(rpc)) return "listAuditEntries".equals(c.getAction()) && !mutation && platformRead(c);
    return RETRY.equals(rpc) && "retryOutboxEvent".equals(c.getAction()) && mutation
        && AdminQueryAccess.permits(c, true);
  }

  public static boolean platformRead(TrustedTenantContext c) {
    return !c.hasTenantId() && AdminQueryAccess.permits(c);
  }

  public static boolean retry(TrustedTenantContext c, String service) {
    return AdminQueryAccess.permits(c, true)
        && (c.hasTenantId() ? Set.of("project", "issue").contains(service) : "auth".equals(service));
  }
}
