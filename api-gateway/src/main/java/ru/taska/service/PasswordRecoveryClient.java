package ru.taska.service;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

@Service
public class PasswordRecoveryClient {
  private final ObjectProvider<ManagedDomainReads> provider;

  public PasswordRecoveryClient(ObjectProvider<ManagedDomainReads> provider) {
    this.provider = provider;
  }

  private ManagedDomainReads reads() {
    var client = provider.getIfAvailable();
    if (client == null)
      throw io.grpc.Status.UNAVAILABLE.withDescription("Recovery unavailable").asRuntimeException();
    return client;
  }

  public Mono<PasswordRecoveryAcknowledgement> request(
      String email, String ip, MutationOptions mutation) {
    return Mono.defer(
        () -> {
          var client = reads();
          return client
              .service(
                  "ACCOUNT_RECOVERY",
                  "auth-service",
                  PasswordRecoveryServiceGrpc.getRequestPasswordRecoveryMethod()
                      .getFullMethodName(),
                  "requestPasswordRecovery",
                  null,
                  Set.of("recovery:request"),
                  true,
                  c ->
                      RequestPasswordRecoveryRpcRequest.newBuilder()
                          .setContext(c)
                          .setEmail(email)
                          .setClientAddress(ip)
                          .setMutation(mutation)
                          .build(),
                  (q, auth) ->
                      ReactorPasswordRecoveryServiceGrpc.newReactorStub(
                              client.channel("auth-service"))
                          .withDeadlineAfter(10, TimeUnit.SECONDS)
                          .withInterceptors(auth)
                          .requestPasswordRecovery(q))
              .onErrorMap(
                  e ->
                      io.grpc.Status.fromThrowable(e).getCode()
                          == io.grpc.Status.Code.UNIMPLEMENTED,
                  e ->
                      io.grpc.Status.UNAVAILABLE
                          .withDescription("Recovery unavailable")
                          .asRuntimeException());
        });
  }

  public Mono<Void> complete(String token, String password, MutationOptions mutation, String ip) {
    return Mono.defer(
        () -> {
          var client = reads();
          return client
              .service(
                  "ACCOUNT_RECOVERY",
                  "auth-service",
                  PasswordRecoveryServiceGrpc.getCompletePasswordRecoveryMethod()
                      .getFullMethodName(),
                  "completePasswordRecovery",
                  null,
                  Set.of("recovery:complete"),
                  true,
                  c ->
                      CompletePasswordRecoveryRpcRequest.newBuilder()
                          .setContext(c)
                          .setToken(token)
                          .setNewPassword(password)
                          .setClientAddress(ip)
                          .setMutation(mutation)
                          .build(),
                  (q, auth) ->
                      ReactorPasswordRecoveryServiceGrpc.newReactorStub(
                              client.channel("auth-service"))
                          .withDeadlineAfter(10, TimeUnit.SECONDS)
                          .withInterceptors(auth)
                          .completePasswordRecovery(q))
              .onErrorMap(
                  e ->
                      io.grpc.Status.fromThrowable(e).getCode()
                          == io.grpc.Status.Code.UNIMPLEMENTED,
                  e ->
                      io.grpc.Status.UNAVAILABLE
                          .withDescription("Recovery unavailable")
                          .asRuntimeException())
              .then();
        });
  }
}
