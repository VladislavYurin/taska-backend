package ru.taska.security.account;

import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.AdministrativeAccess;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class EmailChangeRpc
    extends ReactorAccountEmailChangeServiceGrpc.AccountEmailChangeServiceImplBase {
  private final EmailChangeStore store;
  private final EmailChangeOutbox outbox;

  public EmailChangeRpc(EmailChangeStore store, EmailChangeOutbox outbox) {
    this.store = store;
    this.outbox = outbox;
  }

  private static UUID uuid(String raw) {
    try {
      UUID id = UUID.fromString(raw);
      if (id.toString().equals(raw)) return id;
    } catch (IllegalArgumentException ignored) {
    }
    throw EmailChangeStore.error("VALIDATION_FAILED");
  }

  private record Actor(UUID id, UUID session) {}

  private static Mono<Actor> own(String action) {
    return VerifiedTenantContext.current()
        .map(
            c -> {
              var q = RpcContextBridge.details(c).getContext();
              if (c.actorId() == null
                  || !q.hasSessionId()
                  || !c.action().equals(action)
                  || !Set.of(
                          CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL,
                          CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                      .contains(q.getCredentialKind())
                  || !c.scopes().contains(c.tenantId() == null ? "account:write" : "write"))
                throw EmailChangeStore.error("SESSION_REQUIRED");
              if (AdministrativeAccess.selectedWeb(q))
                throw EmailChangeStore.error("OPERATOR_REQUIRED");
              return new Actor(uuid(c.actorId()), uuid(q.getSessionId()));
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
  public Mono<EmailChangeChallenge> start(Mono<StartEmailChangeRequest> input) {
    return safe(
        input.flatMap(
            q ->
                own("requestAccountEmailChange")
                    .flatMap(
                        a ->
                            store.start(
                                a.id(),
                                a.session(),
                                q.getNewEmail(),
                                q.getCurrentPassword(),
                                q.getClientAddress(),
                                uuid(q.getMutation().getIdempotencyKey())))));
  }

  @Override
  public Mono<com.google.protobuf.Empty> confirm(Mono<ConfirmEmailChangeRequest> input) {
    return safe(
        input
            .flatMap(
                q ->
                    own("confirmAccountEmailChange")
                        .flatMap(
                            a ->
                                store.confirm(
                                    a.id(),
                                    a.session(),
                                    uuid(q.getChallengeId()),
                                    q.getCode(),
                                    uuid(q.getMutation().getIdempotencyKey()))))
            .thenReturn(com.google.protobuf.Empty.getDefaultInstance()));
  }

  @Override
  public Mono<EmailChangeChallenge> resend(Mono<ResendEmailChangeRequest> input) {
    return safe(
        input.flatMap(
            q ->
                own("resendAccountEmailChange")
                    .flatMap(
                        a ->
                            store.resend(
                                a.id(),
                                a.session(),
                                uuid(q.getChallengeId()),
                                uuid(q.getMutation().getIdempotencyKey())))));
  }

  @Override
  public Mono<EmailChangeOutboxResult> runOutbox(Mono<RunEmailChangeOutboxRequest> input) {
    return safe(
        input.flatMap(
            q ->
                VerifiedTenantContext.current()
                    .flatMap(
                        c -> {
                          var p = RpcContextBridge.details(c).getContext();
                          if (c.actorId() != null
                              || c.tenantId() != null
                              || !c.action().equals("runEmailChangeOutbox")
                              || !c.scopes().equals(Set.of("account-security:dispatch"))
                              || p.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
                              || !p.getIssuerService().equals("auth-service")
                              || !p.getServiceIdentity().equals("auth-service")
                              || !p.getServicePurpose().equals("ACCOUNT_SECURITY"))
                            throw EmailChangeStore.error("SESSION_REQUIRED");
                          return outbox
                              .run()
                              .map(
                                  n ->
                                      EmailChangeOutboxResult.newBuilder()
                                          .setDispatched(n)
                                          .build());
                        })));
  }
}
