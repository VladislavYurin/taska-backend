package ru.taska.oauth;

import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Fixed application destination; request parameters never choose a redirect origin. */
@Component
public final class TenantConsentNavigation {
  private final String connectUri;

  public TenantConsentNavigation(
      TenantOAuthGrants tenants,
      @Value("${taska.oauth.application-connect-uri:}") String configured) {
    connectUri = configured;
    if (!tenants.enabled()) return;
    try {
      var uri = URI.create(configured);
      if (!"https".equals(uri.getScheme())
          || uri.getHost() == null
          || uri.getUserInfo() != null
          || uri.getQuery() != null
          || uri.getFragment() != null
          || !"/connect".equals(uri.getRawPath())) throw new IllegalArgumentException();
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException(
          "Native OAuth requires an absolute HTTPS application /connect URI");
    }
  }

  public String connectUri() {
    return connectUri;
  }
}
