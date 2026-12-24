package ru.taska.filter;

import io.grpc.Status;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import mapper.GrpcErrorDetails;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.domain.EndpointSecurity;
import ru.taska.domain.GatewayContext;
import ru.taska.domain.GatewayTokenKind;
import ru.taska.domain.GlobalRole;
import ru.taska.mapper.ContextMapper;
import ru.taska.security.tenant.AdminAuditAccess;
import ru.taska.security.tenant.AdminQueryAccess;
import ru.taska.security.tenant.AdminIntegrationAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.transport.grpc.GrpcAuthServiceClient;

/**
 * Фабрика для построения {@link ru.taska.domain.GatewayContext} в зависимости от типа безопасности
 * эндпоинта.
 */
@Slf4j
@Component
@org.springframework.context.annotation.Import(ru.taska.security.McpMarkerVerifier.class)
@RequiredArgsConstructor(onConstructor_ = @org.springframework.beans.factory.annotation.Autowired)
public class GatewayContextFactory {

  @Value("${spring.application.name}")
  private String nodeId;

  private static final EndpointAccessPolicy PAT_POLICY = EndpointAccessPolicy.load();

  private final BearerTokenExtractor bearerTokenExtractor;
  private final GrpcAuthServiceClient authServiceClient;
  private final ContextMapper contextMapper;
  private final ru.taska.security.McpMarkerVerifier markerVerifier;

  public GatewayContextFactory(
      BearerTokenExtractor extractor, GrpcAuthServiceClient auth, ContextMapper mapper) {
    this(extractor, auth, mapper, new ru.taska.security.McpMarkerVerifier("", 10000));
  }

  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.beans.factory.ObjectProvider<
          ru.taska.security.tenant.RpcContextSecurity>
      trustedSecurity;

  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.beans.factory.ObjectProvider<
          ru.taska.api.b2b.v1.ReactorGatewayCredentialServiceGrpc
              .ReactorGatewayCredentialServiceStub>
      credentialStubs;

  @Value("${taska.rpc.context.enabled:false}")
  private boolean trustedEnabled;

  /**
   * Строит {@link ru.taska.domain.GatewayContext} в соответствии с типом безопасности эндпоинта.
   *
   * @param requestId идентификатор запроса
   * @param exchange текущий запрос
   * @param secured тип безопасности эндпоинта
   * @return контекст запроса
   */
  public Mono<GatewayContext> buildContext(
      String requestId, ServerWebExchange exchange, EndpointSecurity secured) {
    return switch (secured) {
      case PUBLIC ->
          Mono.fromSupplier(
              () -> {
                if (markerVerifier.hasMarker(exchange.getRequest()))
                  throw ru.taska.security.McpMarkerVerifier.rejected();
                return new GatewayContext(requestId, nodeId, null);
              });
      case PROTECTED, JWT_SESSION_REQUIRED -> buildSecuredContext(exchange, requestId, secured);
      case GLOBAL_ADMIN_REQUIRED -> buildAdminContext(exchange, requestId);
    };
  }

  /**
   * Строит контекст для защищённого эндпоинта: извлекает Bearer-токен из запроса и валидирует его
   * через auth-сервис.
   *
   * @param exchange текущий запрос
   * @param requestId идентификатор запроса
   * @return контекст запроса с заполненным {@link ru.taska.domain.GatewayUserContext}
   */
  private Mono<GatewayContext> resolveUserContext(ServerWebExchange exchange, String requestId) {
    if (trustedEnabled) return resolveTrustedUserContext(exchange, requestId);
    return Mono.fromCallable(() -> bearerTokenExtractor.extract(exchange, requestId))
        .flatMap(
            token ->
                authServiceClient
                    .validateAccessToken(requestId, nodeId, token)
                    .map(
                        response -> {
                          var proto = response.getUserContext();
                          log.info(
                              "[{}] User context resolved: userId={}, tokenKind={}, tokenId={}",
                              requestId,
                              proto.getUserId(),
                              proto.getTokenKind(),
                              proto.hasTokenId() ? proto.getTokenId() : null);
                          var user = contextMapper.mapToGatewayUserContext(proto);
                          ru.taska.domain.ActionChannel channel;
                          if (user.tokenKind() == GatewayTokenKind.DELEGATION) {
                            if (markerVerifier.hasMarker(exchange.getRequest()))
                              throw ru.taska.security.McpMarkerVerifier.rejected();
                            channel = ru.taska.domain.ActionChannel.MCP;
                          } else
                            channel =
                                markerVerifier.resolve(
                                    exchange.getRequest(),
                                    requestId,
                                    token,
                                    user.tokenKind() == GatewayTokenKind.PAT);
                          return new GatewayContext(requestId, nodeId, user, channel);
                        }));
  }

  private record TenantTarget(String id, String action) {}

  private static final java.util.regex.Pattern QUOTAS =
      java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/quotas$");

  private static boolean isAdminRead(String path, String method) {
    return ("GET".equals(method) || "HEAD".equals(method))
        && (path.equals("/api/v1/readonly/catalog")
            || path.matches("/api/v1/readonly/[^/]+/[^/]+(?:/[^/]+)?"));
  }

  private static boolean isTenantListPath(String path, String method) {
    return ("GET".equals(method) || "HEAD".equals(method)) && "/api/v1/tenants".equals(path);
  }

  private static TenantTarget tenantTarget(String path, String method) {
    var quotas = QUOTAS.matcher(path);
    if (("GET".equals(method) || "HEAD".equals(method)) && quotas.matches())
      return new TenantTarget(canonicalTenantId(quotas.group(1)), "getTenantQuotas");
    if (path.contains("/billing/")) {
      var ownerRoute =
          java.util.regex.Pattern.compile(
                  "^/api/v1/tenants/([^/]+)/billing/(periods|plan-changes|renewal-cancellation|autopay(?:/options)?|payment-methods(?:/setups(?:/[^/]+/confirm)?|/[^/]+)|invoices(?:/[^/]+(?:/checkout)?)?|checkout/[^/]+)$")
              .matcher(path);
      if (ownerRoute.matches()) {
        String route = ownerRoute.group(2).replaceFirst("^(invoices|checkout)/[^/]+", "$1/{}")
            .replaceFirst("^payment-methods/setups/[^/]+/confirm$", "payment-methods/setups/{}/confirm")
            .replaceFirst("^payment-methods/(?!setups)[^/]+$", "payment-methods/{}");
        String action =
            switch (("HEAD".equals(method) ? "GET" : method) + " " + route) {
              case "GET periods" -> "listSubscriptionPeriods";
              case "POST plan-changes" -> "changeSubscriptionPlan";
              case "PUT renewal-cancellation" -> "cancelSubscriptionRenewal";
              case "DELETE renewal-cancellation" -> "resumeSubscriptionRenewal";
              case "GET autopay/options" -> "getAutopayOptions";
              case "POST payment-methods/setups" -> "createPaymentMethodSetup";
              case "POST payment-methods/setups/{}/confirm" -> "confirmPaymentMethodSetup";
              case "DELETE payment-methods/{}" -> "revokePaymentMethod";
              case "PUT autopay" -> "setAutopayConsent";
              case "GET invoices" -> "listInvoices";
              case "POST invoices" -> "createInvoice";
              case "GET invoices/{}" -> "getInvoice";
              case "GET checkout/{}" -> "getCheckout";
              case "POST invoices/{}/checkout" -> "createCheckout";
              default -> null;
            };
        if (action != null) return new TenantTarget(canonicalTenantId(ownerRoute.group(1)), action);
      }
    }
    if (path.contains("/disputes")) {
      var read = java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/billing/disputes$").matcher(path);
      if (read.matches() && ("GET".equals(method) || "HEAD".equals(method)))
        return new TenantTarget(canonicalTenantId(read.group(1)), "listDisputes");
      var outcome = java.util.regex.Pattern.compile(
          "^/api/v1/admin/tenants/([^/]+)/disputes/[^/]+/outcome$").matcher(path);
      if (outcome.matches() && "POST".equals(method))
        return new TenantTarget(canonicalTenantId(outcome.group(1)), "recordDisputeOutcome");
    }
    if (path.contains("/refunds")) {
      var refunds =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/billing/refunds(?:/([^/]+))?$")
              .matcher(path);
      if (refunds.matches()) {
        if ("GET".equals(method) || "HEAD".equals(method))
          return new TenantTarget(
              canonicalTenantId(refunds.group(1)),
              refunds.group(2) == null ? "listRefunds" : "getRefund");
        if ("POST".equals(method) && refunds.group(2) == null)
          return new TenantTarget(
              canonicalTenantId(refunds.group(1)), "requestFullSubscriptionRefund");
      }
      var operator =
          java.util.regex.Pattern.compile(
                  "^/api/v1/admin/tenants/([^/]+)/refunds/[^/]+/(decision|submit|confirm)$")
              .matcher(path);
      if ("POST".equals(method) && operator.matches())
        return new TenantTarget(
            canonicalTenantId(operator.group(1)),
            switch (operator.group(2)) {
              case "decision" -> "decideRefund";
              case "submit" -> "submitRefund";
              case "confirm" -> "confirmRefund";
              default -> throw new IllegalStateException();
            });
    }
    if ("GET".equals(method) || "HEAD".equals(method)) {
      var document = java.util.regex.Pattern.compile(
          "^/api/v1/tenants/([^/]+)/billing/invoices/[^/]+/document$").matcher(path);
      if (document.matches())
        return new TenantTarget(canonicalTenantId(document.group(1)), "downloadInvoiceDocument");
    }
    if ("GET".equals(method) || "HEAD".equals(method) || "PUT".equals(method)) {
      var profile =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/billing/profile$").matcher(path);
      if (profile.matches())
        return new TenantTarget(
            canonicalTenantId(profile.group(1)),
            "PUT".equals(method) ? "putBillingProfile" : "getBillingProfile");
    }
    var exports = java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/exports(?:/([^/]+)(/content)?)?$").matcher(path);
    if (exports.matches()) {
      if ("POST".equals(method) && exports.group(2)==null)
        return new TenantTarget(canonicalTenantId(exports.group(1)), "createTenantExport");
      if (("GET".equals(method)||"HEAD".equals(method)) && exports.group(2)!=null)
        return new TenantTarget(canonicalTenantId(exports.group(1)),
            exports.group(3)==null ? "getTenantExport" : "downloadTenantExport");
    }
    if ("POST".equals(method)) {
      var resend =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/invitations/[^/]+/resend$")
              .matcher(path);
      if (resend.matches())
        return new TenantTarget(canonicalTenantId(resend.group(1)), "resendTenantInvitation");
      var transfer =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/ownership-transfer$")
              .matcher(path);
      if (transfer.matches())
        return new TenantTarget(canonicalTenantId(transfer.group(1)), "transferTenantOwnership");
      var deletion =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/projects/[^/]+/deletion$")
              .matcher(path);
      if (deletion.matches())
        return new TenantTarget(canonicalTenantId(deletion.group(1)), "deleteProject");
    }
    if ("PUT".equals(method) || "DELETE".equals(method)) {
      var revoke =
          java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/invitations/[^/]+$").matcher(path);
      if ("DELETE".equals(method) && revoke.matches())
        return new TenantTarget(canonicalTenantId(revoke.group(1)), "revokeTenantInvitation");
      var pause = java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)/pause$").matcher(path);
      if (pause.matches())
        return new TenantTarget(
            canonicalTenantId(pause.group(1)),
            "PUT".equals(method) ? "pauseTenant" : "resumeTenant");
      var block =
          java.util.regex.Pattern.compile("^/api/v1/admin/tenants/([^/]+)/platform-block$")
              .matcher(path);
      if ("PUT".equals(method) && block.matches())
        return new TenantTarget(canonicalTenantId(block.group(1)), "setPlatformBlock");
    }
    if (!"GET".equals(method) && !"HEAD".equals(method) && !"PATCH".equals(method)) return null;
    var matcher = java.util.regex.Pattern.compile("^/api/v1/tenants/([^/]+)$").matcher(path);
    if (!matcher.matches()) return null;
    var id = canonicalTenantId(matcher.group(1));
    return new TenantTarget(id, "PATCH".equals(method) ? "renameTenant" : "getTenant");
  }

  private static String canonicalTenantId(String supplied) {
    try {
      var parsed = java.util.UUID.fromString(supplied);
      if (!parsed.toString().equalsIgnoreCase(supplied)) throw new IllegalArgumentException();
      return parsed.toString();
    } catch (IllegalArgumentException e) {
      throw Status.INVALID_ARGUMENT.withDescription("Invalid tenant id").asRuntimeException();
    }
  }

  private static io.grpc.StatusRuntimeException denied(String code) {
    return Status.PERMISSION_DENIED
        .withDescription(code)
        .asRuntimeException(GrpcErrorDetails.encode(Map.of("code", code)));
  }

  private static boolean sameTenant(String bound, String supplied) {
    return canonicalTenantId(bound).equals(canonicalTenantId(supplied));
  }

  private Mono<GatewayContext> resolveTrustedUserContext(
      ServerWebExchange exchange, String requestId) {
    return resolveTrustedUserContext(exchange, requestId, null);
  }

  /**
   * A separate primary admin check for the PROJECT_DELETE fallback; never derives authority from
   * URL.
   */
  public Mono<GatewayContext> projectOperationContext(
      ServerWebExchange exchange, UUID tenant, String requestId) {
    if (!trustedEnabled) return Mono.error(Status.UNAVAILABLE.asRuntimeException());
    return resolveTrustedUserContext(
        exchange, requestId, new TenantTarget(tenant.toString(), "getProjectDeletion"));
  }

  private Mono<GatewayContext> resolveTrustedUserContext(
      ServerWebExchange exchange, String requestId, TenantTarget explicitTarget) {
    return Mono.defer(
        () -> {
          var stub = credentialStubs.getIfAvailable();
          var security = trustedSecurity.getIfAvailable();
          if (stub == null || security == null)
            return Mono.error(Status.UNAVAILABLE.asRuntimeException());
          try {
            java.util.UUID.fromString(requestId);
          } catch (IllegalArgumentException e) {
            return Mono.error(
                Status.INVALID_ARGUMENT
                    .withDescription("Invalid X-Request-Id")
                    .asRuntimeException());
          }
          String token = bearerTokenExtractor.extract(exchange, requestId);
          String path = EndpointAccessPolicy.canonicalPath(exchange.getRequest());
          String method = exchange.getRequest().getMethod().name();
          var target = explicitTarget != null ? explicitTarget : tenantTarget(path, method);
          boolean tenantList = isTenantListPath(path, method);
          var credentialRequest =
              ru.taska.api.b2b.v1.ResolveGatewayCredentialRequest.newBuilder().setCredential(token);
          if (target != null)
            credentialRequest.setTargetTenantId(target.id()).setTargetAction(target.action());
          return stub.withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
              .resolveGatewayCredential(credentialRequest.build())
              .flatMap(
                  resolved -> {
                    var user = contextMapper.mapToGatewayUserContext(resolved.getUser());
                    var binding = selectIntegrationTarget(exchange,resolved.getBinding());
                    if (!binding.getActorUserId().equals(user.userId()))
                      return Mono.error(Status.UNAUTHENTICATED.asRuntimeException());
                    if (tenantList
                        && (binding.hasTenantId()
                            || binding.getCredentialKind()
                                != ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                            || !binding.getScopesList().contains("tenants:select")))
                      return Mono.error(denied("SCOPE_DENIED"));
                    if (target != null
                        && (!binding.hasTenantId()
                            || !sameTenant(binding.getTenantId(), target.id())))
                      return Mono.error(denied("TENANT_MISMATCH"));
                    if (target != null
                        && AdministrativeAccess.rejectsCheckoutTarget(target.action(), binding))
                      return Mono.error(denied("SCOPE_DENIED"));
                    if (target != null
                        && !binding
                            .getScopesList()
                            .contains(
                                AdministrativeAccess.readOnlyTarget(target.action())
                                    ? "read"
                                    : "write")) return Mono.error(denied("SCOPE_DENIED"));
                    var suppliedTenants =
                        exchange.getRequest().getHeaders().getOrEmpty("X-Tenant-Id");
                    if (suppliedTenants.size() > 1) return Mono.error(denied("TENANT_MISMATCH"));
                    String selected = exchange.getRequest().getHeaders().getFirst("X-Tenant-Id");
                    if (selected != null
                        && (!binding.hasTenantId() || !sameTenant(binding.getTenantId(), selected)))
                      return Mono.error(denied("TENANT_MISMATCH"));
                    // A URL tenant is a target assertion, never an authority source.
                    var matcher =
                        java.util.regex.Pattern.compile(
                                "^/api/v1/(?:tenants|companies)/([^/]+)(?:/|$)")
                            .matcher(path);
                    if (matcher.find()
                        && binding.hasTenantId()
                        && !sameTenant(binding.getTenantId(), matcher.group(1)))
                      return Mono.error(denied("TENANT_MISMATCH"));
                    if (user.tokenKind()==GatewayTokenKind.DELEGATION && markerVerifier.hasMarker(exchange.getRequest()))
                      return Mono.error(ru.taska.security.McpMarkerVerifier.rejected());
                    var channel = user.tokenKind()==GatewayTokenKind.DELEGATION
                        ? ru.taska.domain.ActionChannel.MCP : markerVerifier.resolve(
                            exchange.getRequest(),
                            requestId,
                            token,
                            user.tokenKind() == GatewayTokenKind.PAT);
                    var now = java.time.Instant.now();
                    var claims =
                        binding.toBuilder()
                            .setContextVersion(1)
                            .setIssuerService("api-gateway")
                            .setAudienceService("api-gateway")
                            .setAction("gatewayRequest")
                            .setIssuedAt(now.toString())
                            .setExpiresAt(now.plusSeconds(30).toString())
                            .setAssertionId(java.util.UUID.randomUUID().toString());
                    boolean query = isAdminRead(path, method);
                    boolean journal = ("GET".equals(method) || "HEAD".equals(method))
                        && "/api/v1/readonly/audit-entries".equals(path);
                    var retryTarget = java.util.regex.Pattern
                        .compile("/api/v1/admin/outbox/(auth|issue|project)/[^/]+/retry").matcher(path);
                    boolean retry = "POST".equals(method) && retryTarget.matches();
                    var adminScope = exchange.getRequest().getHeaders().getOrEmpty("X-Admin-Scope");
                    if (!adminScope.isEmpty() && AdminIntegrationAccess.integration(binding)) {
                      if (!(query || journal || retry) || !adminScope.equals(java.util.List.of("PLATFORM"))
                          || binding.hasTenantId() || binding.getAdministrativeScope().getKind()
                             != ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_PLATFORM)
                        return Mono.error(denied("ADMIN_SCOPE_DENIED"));
                    } else if (!adminScope.isEmpty()) {
                      if (!adminScope.equals(java.util.List.of("PLATFORM"))
                          || !(query || journal || retry)
                          || user.globalRole() != GlobalRole.GLOBAL_ADMIN
                          || binding.hasTenantId() || binding.hasAdministrativeScope()
                          || binding.getCredentialKind()
                              != ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                        return Mono.error(denied("ADMIN_SCOPE_DENIED"));
                      // This is a requested scope. The next online authorization checks role and MFA.
                      claims.clearScopes().addScopes(retry ? "write" : "read")
                          .setAdministrativeScope(ru.taska.api.b2b.v1.AdminScope.newBuilder()
                              .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_PLATFORM))
                          .setAdministrativeLevel(retry
                              ? ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY
                              : ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_READ);
                    }
                    if ((query && !AdminQueryAccess.permits(claims.build()))
                        || (journal && !AdminAuditAccess.platformRead(claims.build()))
                        || (retry && !AdminAuditAccess.retry(claims.build(), retryTarget.group(1))))
                      return Mono.error(denied("ADMIN_SCOPE_DENIED"));
                    if ((query || journal || retry) && AdminIntegrationAccess.integration(binding))
                      claims.clearScopes().addScopes(retry ? "write" : "read");
                    var header =
                        ru.taska.api.common.v1.Header.newBuilder()
                            .setRequestId(requestId)
                            .setNodeId(nodeId)
                            .setActionChannel(channel.name());
                    if (user.tokenId() != null) header.setTokenId(user.tokenId());
                    var context =
                        ru.taska.api.b2b.v1.RequestContext.newBuilder()
                            .setHeader(header)
                            .setContext(claims)
                            .build();
                    boolean write =
                        !java.util.Set.of("GET", "HEAD", "OPTIONS")
                            .contains(exchange.getRequest().getMethod().name());
                    return security
                        .authorize(
                            context,
                            "gatewayRequest",
                            new ru.taska.security.tenant.RpcContextSecurity.Policy(
                                binding.hasTenantId(), write))
                        .map(
                            verified ->
                                new GatewayContext(requestId, nodeId, user, channel, verified));
                  });
        });
  }

  /**
   * Маппит пользовательский контекст полученный в resloveUserContext
   *
   * @param exchange текущий запрос
   * @param requestId идентификатор запроса
   * @return контекст запроса с заполненным {@link ru.taska.domain.GatewayContext}
   */
  private Mono<GatewayContext> buildSecuredContext(
      ServerWebExchange exchange, String requestId, EndpointSecurity security) {
    return resolveUserContext(exchange, requestId)
        .map(
            context -> {
              enforcePatPolicy(exchange, context, security);
              return context;
            });
  }

  /**
   * Проверяет глобальную роль пользователя и маппит пользовательский контекст полученный в
   * resloveUserContext
   *
   * @param exchange текущий запрос
   * @param requestId идентификатор запроса
   * @return контекст запроса с заполненным {@link ru.taska.domain.GatewayContext}
   */
  private Mono<GatewayContext> buildAdminContext(ServerWebExchange exchange, String requestId) {
    return resolveUserContext(exchange, requestId)
        .flatMap(
            context -> {
              var userContext = context.userContext();
              enforcePatPolicy(exchange, context, EndpointSecurity.GLOBAL_ADMIN_REQUIRED);
              if (!userContext.globalRole().equals(GlobalRole.GLOBAL_ADMIN)) {
                log.debug("User doesn't have permission: {}", userContext.userId());
                return Mono.error(
                    Status.PERMISSION_DENIED
                        .withDescription("User doesn't have permission")
                        .asRuntimeException());
              }
              return Mono.just(context);
            });
  }

  static TrustedTenantContext selectIntegrationTarget(ServerWebExchange exchange,TrustedTenantContext binding){
    if (!AdminIntegrationAccess.integration(binding) || binding.hasTenantId()) return binding;
    var selected=exchange.getRequest().getHeaders().getFirst("X-Tenant-Id");
    if (selected==null) {
      var scope=binding.getAdministrativeScope();
      if (scope.getKind()==ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_PLATFORM
          && scope.getTenantIdsCount()==0) return binding;
      if (scope.getTenantIdsCount()!=1) throw denied("ADMIN_SCOPE_DENIED");
      selected=scope.getTenantIds(0);
    }
    try {
      return AdminIntegrationAccess.select(binding,canonicalTenantId(selected));
    } catch (IllegalArgumentException error) {
      throw denied("TENANT_MISMATCH");
    }
  }

  static boolean integrationEndpoint(TrustedTenantContext c,String path,String method) {
    if (!AdminIntegrationAccess.integration(c)) return false;
    var quotas = QUOTAS.matcher(path);
    if (("GET".equals(method) || "HEAD".equals(method)) && quotas.matches())
      return AdminIntegrationAccess.tenant(c)
          && c.getScopesList().contains("read")
          && sameTenant(c.getTenantId(), quotas.group(1));
    if (isAdminRead(path,method)) return AdminQueryAccess.permits(c);
    if (("GET".equals(method)||"HEAD".equals(method)) && "/api/v1/readonly/audit-entries".equals(path))
      return AdminAuditAccess.platformRead(c);
    var retry=java.util.regex.Pattern.compile("/api/v1/admin/outbox/(auth|issue|project)/[^/]+/retry").matcher(path);
    if ("POST".equals(method)&&retry.matches()) return AdminAuditAccess.retry(c,retry.group(1));
    if (AdminIntegrationAccess.accounts(c) &&
        ("GET".equals(method) && path.matches("/api/v1/admin/accounts/[a-fA-F0-9-]{36}")
        ||"POST".equals(method) && path.matches("/api/v1/admin/accounts/[a-fA-F0-9-]{36}/(actions|deletion)"))) return true;
    return false;
  }

  private static void enforcePatPolicy(
      ServerWebExchange exchange, GatewayContext context, EndpointSecurity security) {
    var user=context.userContext();
    if (security == EndpointSecurity.JWT_SESSION_REQUIRED) {
      exchange.getResponse().getHeaders().setCacheControl("private, no-store");
    }
    if (user.tokenKind() == GatewayTokenKind.JWT) return;
    String path = EndpointAccessPolicy.canonicalPath(exchange.getRequest());
    if (context.verified()!=null) {
      var c=RpcContextBridge.details(context.verified()).getContext();
      if (AdminIntegrationAccess.integration(c)) {
        if (user.globalRole()!=GlobalRole.GLOBAL_ADMIN) throw denied("ADMIN_GRANT_REQUIRED");
        if (integrationEndpoint(c,path,exchange.getRequest().getMethod().name())) return;
        // Only a singleton projection can be used on ordinary tenant resource endpoints.
        if (!AdminIntegrationAccess.tenant(c)) throw denied("ADMIN_SCOPE_DENIED");
      }
    }
    String scope = PAT_POLICY.scope(exchange.getRequest());
    if (security == EndpointSecurity.GLOBAL_ADMIN_REQUIRED
        || security == EndpointSecurity.JWT_SESSION_REQUIRED
        || "session".equals(scope)
        || path.startsWith("/api/v1/admin/")
        || path.startsWith("/api/v1/readonly/")) {
      throw Status.PERMISSION_DENIED
          .withDescription("A JWT session is required")
          .asRuntimeException(GrpcErrorDetails.encode(Map.of("reason", "SESSION_REQUIRED")));
    }
    if (!user.scopes().contains(scope)) {
      throw Status.PERMISSION_DENIED
          .withDescription("Insufficient token scope")
          .asRuntimeException(
              GrpcErrorDetails.encode(
                  Map.of("reason", "INSUFFICIENT_SCOPE", "requiredScope", scope)));
    }
  }
}
