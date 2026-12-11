package ru.taska.security.account;

import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class AdminEmailRpc
    extends ReactorAdminEmailEnrollmentServiceGrpc.AdminEmailEnrollmentServiceImplBase {
  private final AdminEmailStore store;

  public AdminEmailRpc(AdminEmailStore store) {
    this.store = store;
  }

  private static UUID uuid(String s) {
    try {
      var id = UUID.fromString(s);
      if (id.toString().equals(s)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw EmailChangeStore.error("VALIDATION_FAILED");
  }

  private static Mono<AdminEmailStore.Authority> authority(String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              if (c.tenantId() != null || !c.action().equals(action))
                throw EmailChangeStore.error("OPERATOR_REQUIRED");
              if (c.scopes().equals(Set.of("admin-email:recover"))
                  && c.actorId() == null
                  && !q.hasSessionId()
                  && q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_SERVICE
                  && q.getIssuerService().equals("taska-operator")
                  && q.getServiceIdentity().equals("taska-operator")
                  && q.getServicePurpose().equals("ADMIN_EMAIL_RECOVERY"))
                return new AdminEmailStore.Authority("service:taska-operator", null, null);
              if (c.scopes().equals(Set.of("account:write"))
                  && c.actorId() != null
                  && q.hasSessionId()
                  && q.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL)
                return new AdminEmailStore.Authority(
                    "user:" + uuid(c.actorId()), uuid(c.actorId()), uuid(q.getSessionId()));
              throw EmailChangeStore.error("OPERATOR_REQUIRED");
            });
  }

  private static <T> Mono<T> safe(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(
            ru.taska.exception.DomainException.class,
            mapper.GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(mapper.GrpcExceptionMapper::toGrpcStatus);
  }

  @Override
  public Mono<EmailChangeChallenge> start(Mono<StartAdminEmailRequest> input) {
    return safe(
        input.flatMap(
            q ->
                authority("startAdminEmailEnrollment")
                    .flatMap(
                        a ->
                            store.start(
                                a,
                                uuid(q.getUserId()),
                                q.getNewEmail(),
                                q.getReason(),
                                uuid(q.getMutation().getIdempotencyKey())))));
  }

  @Override
  public Mono<com.google.protobuf.Empty> confirm(Mono<ConfirmAdminEmailRequest> input) {
    return safe(
        input
            .flatMap(
                q ->
                    authority("confirmAdminEmailEnrollment")
                        .flatMap(
                            a ->
                                store.confirm(
                                    a,
                                    uuid(q.getUserId()),
                                    uuid(q.getChallengeId()),
                                    q.getCode(),
                                    uuid(q.getMutation().getIdempotencyKey()))))
            .thenReturn(com.google.protobuf.Empty.getDefaultInstance()));
  }
}
