package ru.taska.security.tenant;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.util.List;
import java.util.Map;
import java.util.Set;
import mapper.GrpcErrorDetails;
import ru.taska.api.b2b.v1.AdminGrant;
import ru.taska.api.b2b.v1.AdminScope;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.oauth.v1.ConnectedAppsServiceGrpc;
import ru.taska.api.oauth.v1.RevokeConnectedAppRequest;

/** Legacy actor/tenant/header подтверждают проверенное происхождение, но не дают полномочий. */
final class RpcMessageClaims {
  private RpcMessageClaims() {}

  static void validate(Message request, String rpc, RequestContext context) {
    var route = RpcRoutePolicies.all().get(rpc);
    if (route == null) return;
    var c = context.getContext();
    if (!route.action().equals(c.getAction()) || !route.audience().equals(c.getAudienceService()))
      throw Status.PERMISSION_DENIED.asRuntimeException();
    boolean globalAdminAvatar = route.scope().equals(RpcRoutePolicies.GLOBAL_ADMIN_AVATAR_WEB);
    // Глобальная сессия для аватара приходит без tenant и grant. Право проверяет auth-service.
    if ((route.scope().equals("GLOBAL_TENANT_LIST") || globalAdminAvatar)
        && (c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
            || c.hasTenantId()
            || c.hasGrantId()
            || c.hasGrantGeneration()
            || c.hasMembershipGeneration()
            || hasAdministrativeClaims(c)
            || !c.hasSessionId()
            || !c.getSessionId().equals(c.getCredentialId())))
      throw Status.PERMISSION_DENIED.asRuntimeException();
    if (route.scope().equals("TENANT_OWNER_OR_ADMIN")) {
      if (AdminIntegrationAccess.tenant(c)) {
        if (!c.getScopesList().contains(route.mutation() ? "write" : "read"))
          throw Status.PERMISSION_DENIED.asRuntimeException();
      } else if (hasAdministrativeClaims(c)) {
        var scope = c.getAdministrativeScope();
        if ((c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
            && c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
            || !c.hasTenantId()
            || c.hasGrantId()
            || c.hasGrantGeneration()
            || c.hasMembershipGeneration()
            || c.getManageGlobalAccounts()
            || !c.hasSessionId()
            || !c.getSessionId().equals(c.getCredentialId())
            || scope.getKind() != AdminScope.KindValue.KIND_TENANT_SET
            || scope.getTenantIdsCount() != 1
            || !scope.getTenantIds(0).equals(c.getTenantId())
            || (c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_READ
                && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY)
            || (route.mutation()
                && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY))
          throw Status.PERMISSION_DENIED.asRuntimeException();
      } else if (c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
          || c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_PAT
          || c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_ADMIN_OAUTH) {
        throw Status.PERMISSION_DENIED.asRuntimeException();
      }
    }
    if (AdminAuditAccess.registered(rpc)) {
      if (!AdminAuditAccess.permits(c, rpc, route.mutation())
          || (AdminAuditAccess.RETRY.equals(rpc)
              && (!(request instanceof ru.taska.api.admin.v1.RetryOutboxEventRequest retry)
                  || !AdminAuditAccess.retry(c, retry.getBody().getServiceKey()))))
        throw Status.PERMISSION_DENIED.asRuntimeException();
    } else if (AdminQueryAccess.registered(rpc, c.getAction())) {
      if (!AdminQueryAccess.permits(c)) throw Status.PERMISSION_DENIED.asRuntimeException();
    } else if (route.scope().equals("ADMIN_EXPLICIT_SCOPE")) {
      if (!c.hasAdministrativeScope()
          || !c.hasAdministrativeLevel()
          || !c.hasGrantId()
          || c.getGrantId().isBlank()
          || !c.hasGrantGeneration()
          || c.getGrantGeneration().isBlank()
          || (c.getAdministrativeScope().getKind() != AdminScope.KindValue.KIND_PLATFORM
              && c.getAdministrativeScope().getKind() != AdminScope.KindValue.KIND_TENANT_SET)
          || (c.getAdministrativeScope().getKind() == AdminScope.KindValue.KIND_TENANT_SET
              && (!c.hasTenantId()
                  || !c.getAdministrativeScope().getTenantIdsList().contains(c.getTenantId())))
          || (c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_READ
              && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY)
          || (route.mutation() && c.getAdministrativeLevel() != AdminGrant.LevelValue.LEVEL_MODIFY))
        throw Status.PERMISSION_DENIED.asRuntimeException();
    }
    if (route.scope().equals("OPERATOR_ADMIN_EMAIL")) {
      boolean operator =
          c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_SERVICE
              && !c.hasActorUserId()
              && !c.hasSessionId()
              && c.getIssuerService().equals("taska-operator")
              && c.getServiceIdentity().equals("taska-operator")
              && c.getServicePurpose().equals("ADMIN_EMAIL_RECOVERY")
              && Set.copyOf(c.getScopesList()).equals(Set.of("admin-email:recover"));
      boolean web =
          c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
              && c.getIssuerService().equals("api-gateway")
              && c.getServiceIdentity().isEmpty()
              && c.getServicePurpose().isEmpty()
              && c.hasActorUserId()
              && c.hasSessionId()
              && c.getSessionId().equals(c.getCredentialId())
              && Set.copyOf(c.getScopesList()).equals(Set.of("account:write"));
      if (c.hasTenantId()
          || c.hasGrantId()
          || c.hasGrantGeneration()
          || c.hasMembershipGeneration()
          || hasAdministrativeClaims(c)
          || !(operator || web)) throw Status.PERMISSION_DENIED.asRuntimeException();
    }
    // Исключение относится только к чтениям профиля; управление credentials остаётся web-only.
    boolean profileRead =
        !route.mutation() && rpc.startsWith("ru.taska.profile.v1.ProfileService/");
    if (route.scope().equals("GLOBAL_SELF_SESSION_FOR_MUTATION")
        && !profileRead
        && c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
        && c.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
      throw Status.PERMISSION_DENIED
          .withDescription("Требуется web-сессия аккаунта")
          .asRuntimeException(GrpcErrorDetails.encode(Map.of("reason", "SESSION_REQUIRED")));
    String scope =
        switch (route.scope()) {
          case "OPERATOR_ADMIN_EMAIL" ->
              c.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL
                  ? "account:write"
                  : "admin-email:recover";
          case RpcRoutePolicies.GLOBAL_ADMIN_AVATAR_WEB -> "account:write";
          case "TENANT_STORAGE_ADMISSION" -> storageAdmissionScope(request);
          case "GLOBAL_TENANT_LIST" -> "tenants:select";
          default -> route.mutation() ? "write" : "read";
        };
    if (globalAdminAvatar && c.getScopesCount() != 1)
      throw Status.PERMISSION_DENIED.asRuntimeException();
    if (!c.getScopesList().contains(scope)
        && !(route.scope().equals("GLOBAL_SELF_SESSION_FOR_MUTATION")
            && c.getScopesList().contains(route.mutation() ? "account:write" : "account:read")))
      throw Status.PERMISSION_DENIED.asRuntimeException();
    check(
        request,
        c,
        context.getHeader().getRequestId(),
        rpc,
        (route.scope().equals("TENANT_SELF")
                || route.scope().equals("GLOBAL_SELF_SESSION_FOR_MUTATION"))
            && !java.util.Set.of("getUserDetailsByIds", "getAvatarDownloadUrl")
                .contains(route.action()));
  }

  private static String storageAdmissionScope(Message request) {
    if (!(request instanceof ru.taska.api.issue.attachment.v1.AttachmentAdmissionRequest q))
      throw Status.PERMISSION_DENIED.asRuntimeException();
    return q.getPhase().equals("READ") ? "read" : "write";
  }

  private static boolean hasAdministrativeClaims(TrustedTenantContext context) {
    return context.hasAdministrativeScope()
        || context.hasAdministrativeLevel()
        || context.getManageGlobalAccounts();
  }

  /** Account GLOBAL_ADMIN is not an implicit project/grant bypass. */
  static Message stampRoles(Message message, TrustedTenantContext parent) {
    var builder = message.toBuilder();
    for (var entry : message.getAllFields().entrySet()) {
      var f = entry.getKey();
      if (f.getName().equals("context")) continue;
      if (f.getName().equals("global_role")
          && f.getJavaType() == Descriptors.FieldDescriptor.JavaType.ENUM
          && !(parent.hasAdministrativeScope() && parent.hasAdministrativeLevel())) {
        var user = f.getEnumType().findValueByName("GLOBAL_ROLE_USER");
        if (user != null) builder.setField(f, user);
      } else if (f.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE) {
        if (f.isRepeated()) {
          var values = (java.util.List<?>) entry.getValue();
          for (int i = 0; i < values.size(); i++)
            builder.setRepeatedField(f, i, stampRoles((Message) values.get(i), parent));
        } else builder.setField(f, stampRoles((Message) entry.getValue(), parent));
      }
    }
    return builder.build();
  }

  private static void check(
      Message message, TrustedTenantContext c, String requestId, String rpc, boolean selfUserId) {
    // This optional actor_user_id is a filter on historical rows, never the current caller.
    if (AdminAuditAccess.LIST.equals(rpc)
        && message instanceof ru.taska.api.admin.v1.ListAuditEntriesRequestBody) return;
    // Proto3 omits default strings from getAllFields(): required actor bindings cannot rely on it.
    for (var f : message.getDescriptorForType().getFields()) {
      boolean user =
          f.getName().equals("user_id")
              && (selfUserId
                  || rpc.endsWith("/CreateProject")
                  || rpc.endsWith("/ListMyProjects")
                  || rpc.endsWith("/HasProjectMembershipInternal")
                  || message
                      .getDescriptorForType()
                      .getFullName()
                      .equals("ru.taska.common.v1.UserContext"));
      boolean actor =
          Set.of("actor_user_id", "author_user_id").contains(f.getName())
              || (rpc.endsWith("/CreateIssue") && f.getName().equals("reporter_id"));
      if ((user || actor)
          && !f.isRepeated()
          && f.getJavaType() == Descriptors.FieldDescriptor.JavaType.STRING
          && (!c.hasActorUserId() || !c.getActorUserId().equals(message.getField(f))))
        throw Status.PERMISSION_DENIED.asRuntimeException();
      if (f.getName().equals("body")
          && f.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
          && !message.hasField(f))
        check((Message) message.getField(f), c, requestId, rpc, selfUserId);
    }
    // Компания подключения относится к записи OAuth владельца, а не к его веб-сессии.
    boolean connectionTarget =
        message instanceof RevokeConnectedAppRequest
            && rpc.equals(
                ConnectedAppsServiceGrpc.getRevokeConnectedAppMethod().getFullMethodName());
    for (var entry : message.getAllFields().entrySet()) {
      var f = entry.getKey();
      if (f.getName().equals("context")) continue;
      var values = f.isRepeated() ? (List<?>) entry.getValue() : List.of(entry.getValue());
      for (var v : values) {
        if (v instanceof Message child) {
          if (f.getName().equals("header")) {
            var id = child.getDescriptorForType().findFieldByName("request_id");
            if (id != null && !requestId.equals(child.getField(id)))
              throw Status.PERMISSION_DENIED.asRuntimeException();
          }
          check(child, c, requestId, rpc, selfUserId);
        }
        if (f.getName().equals("global_role")
            && v instanceof Descriptors.EnumValueDescriptor role
            && role.getName().equals("GLOBAL_ROLE_GLOBAL_ADMIN")
            && !(c.hasAdministrativeScope() && c.hasAdministrativeLevel()))
          throw Status.PERMISSION_DENIED.asRuntimeException();
        if (v instanceof String value && !value.isBlank()) {
          if (((f.getName().equals("tenant_id") && !connectionTarget)
                  || f.getName().equals("tenant_ids"))
              && (!c.hasTenantId() || !c.getTenantId().equals(value)))
            throw Status.PERMISSION_DENIED.asRuntimeException();
          if ((Set.of("actor_user_id", "author_user_id").contains(f.getName())
                  || (rpc.endsWith("/CreateIssue") && f.getName().equals("reporter_id")))
              && (!c.hasActorUserId() || !c.getActorUserId().equals(value)))
            throw Status.PERMISSION_DENIED.asRuntimeException();
          if (f.getName().equals("user_id")
              && (selfUserId
                  || rpc.endsWith("/CreateProject")
                  || rpc.endsWith("/ListMyProjects")
                  || rpc.endsWith("/HasProjectMembershipInternal")
                  || message
                      .getDescriptorForType()
                      .getFullName()
                      .equals("ru.taska.common.v1.UserContext"))
              && (!c.hasActorUserId() || !c.getActorUserId().equals(value)))
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
      }
    }
  }
}
