package ru.taska.oauth;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.authentication.AuthenticationSuccessHandler;
import org.springframework.security.web.authentication.session.ChangeSessionIdAuthenticationStrategy;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.csrf.CsrfAuthenticationStrategy;
import org.springframework.security.web.csrf.HttpSessionCsrfTokenRepository;
import org.springframework.security.web.savedrequest.RequestCache;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.util.UriComponentsBuilder;

@Controller
public class SocialLoginController {
  static final String NONCE = SocialLoginController.class.getName() + ".nonce";
  private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(SocialLoginController.class);
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final Set<String> ERRORS = Set.of("STATE_INVALID", "SIGNUP_REQUIRED", "ACCOUNT_BLOCKED", "ACCOUNT_LOCKED",
      "EMAIL_NOT_VERIFIED", "PROVIDER_UNAVAILABLE", "PROVIDER_CANCELLED", "RATE_LIMITED", "MFA_REQUIRED");
  private final SocialIdentityClient identity;
  private final OAuthServerProperties policy;
  private final RequestCache requests;
  private final AuthenticationSuccessHandler success;
  private final URI api;
  private final HttpSessionCsrfTokenRepository csrf;

  SocialLoginController(SocialIdentityClient identity, OAuthServerProperties policy, RequestCache requests,
      AuthenticationSuccessHandler success, HttpSessionCsrfTokenRepository csrf,
      @Value("${taska.oauth.api-base-url:https://api.taska.ozero.dev}") URI api) {
    OAuthServerProperties.requireHttps(api);
    if (api.getPath() != null && !api.getPath().isEmpty() && !"/".equals(api.getPath()))
      throw new IllegalArgumentException("OAuth API base must be a canonical HTTPS origin");
    this.identity = identity; this.policy = policy; this.requests = requests; this.success = success; this.api = api; this.csrf = csrf;
  }

  @GetMapping("/login/provider/{provider}")
  void start(@PathVariable String provider, HttpServletRequest request, HttpServletResponse response) throws IOException {
    if (rejectAuthenticated(request, response)) return;
    if (requests.getRequest(request, response) == null) {
      failure(response, "STATE_INVALID"); return;
    }
    String selected = provider.toUpperCase(Locale.ROOT);
    if (!identity.providers().contains(selected)) { failure(response, "PROVIDER_UNAVAILABLE"); return; }
    var session = request.getSession();
    String nonce;
    synchronized (session) {
      // Parallel provider starts belong to one pending browser login. The first callback wins.
      if (session.getAttribute(NONCE) instanceof String existing) nonce = existing;
      else {
        byte[] random = new byte[32]; RANDOM.nextBytes(random);
        nonce = Base64.getUrlEncoder().withoutPadding().encodeToString(random);
        session.setAttribute(NONCE, nonce);
      }
    }
    response.sendRedirect(UriComponentsBuilder.fromUri(api).replacePath("/api/v1/auth/oauth/" + selected.toLowerCase(Locale.ROOT) + "/start")
        .queryParam("target", "oauth").queryParam("binding", binding(nonce)).build().encode().toUriString());
  }

  @GetMapping("/login/provider/callback")
  void callback(@RequestParam(required = false) String code, @RequestParam(required = false) String error,
      HttpServletRequest request, HttpServletResponse response) throws Exception {
    var session = request.getSession(false);
    if (rejectAuthenticated(request, response)) return;
    String nonce = null;
    if (session != null) synchronized (session) {
      nonce = session.getAttribute(NONCE) instanceof String value ? value : null;
      session.removeAttribute(NONCE);
    }
    if (nonce == null || requests.getRequest(request, response) == null) { failure(response, "STATE_INVALID"); return; }
    if (error != null) {
      String reason = "SIGNUP_DISABLED".equals(error) ? "SIGNUP_REQUIRED" : ERRORS.contains(error) ? error : "PROVIDER_UNAVAILABLE";
      // Callback query text is untrusted and may contain credentials; log only the bounded category.
      LOG.info("Social callback refused: reason={}, request_id={}", ERRORS.contains(error) ? error : "UNRECOGNIZED_PROVIDER_ERROR", OAuthRequestCorrelation.current());
      failure(response, reason); return;
    }
    if (code == null || !code.matches("[A-Za-z0-9_-]{43}")) { failure(response, "STATE_INVALID"); return; }
    try {
      var user = identity.claim(code, nonce);
      var actor = UsernamePasswordAuthenticationToken.authenticated(user.getUserId(), null,
          List.of(new SimpleGrantedAuthority("USER")));
      new ChangeSessionIdAuthenticationStrategy().onAuthentication(actor, request, response);
      new CsrfAuthenticationStrategy(csrf).onAuthentication(actor, request, response);
      var context = SecurityContextHolder.createEmptyContext(); context.setAuthentication(actor);
      SecurityContextHolder.setContext(context);
      new HttpSessionSecurityContextRepository().saveContext(context, request, response);
      success.onAuthenticationSuccess(request, response, actor);
    } catch (SocialIdentityClient.Failure failure) { failure(response, failure.reason); }
  }

  private boolean rejectAuthenticated(HttpServletRequest request, HttpServletResponse response) throws IOException {
    if (request.getUserPrincipal() == null) return false;
    requests.removeRequest(request, response);
    if (request.getSession(false) != null) request.getSession(false).removeAttribute(NONCE);
    failure(response, "STATE_INVALID"); return true;
  }

  private void failure(HttpServletResponse response, String reason) throws IOException {
    response.sendRedirect(UriComponentsBuilder.fromUriString(policy.issuer() + "/login")
        .queryParam("error", reason).queryParam("request_id", OAuthRequestCorrelation.current()).build().encode().toUriString());
  }

  static String binding(String nonce) {
    try { return Base64.getUrlEncoder().withoutPadding().encodeToString(
        MessageDigest.getInstance("SHA-256").digest(nonce.getBytes(StandardCharsets.US_ASCII))); }
    catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
  }
}
