package ru.taska.service;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

/** Private owner verification permits only a frozen deletion receipt after access is revoked. */
@Service
public class AccountDeletionClient {
  private final ObjectProvider<ManagedDomainReads> provider;

  public AccountDeletionClient(ObjectProvider<ManagedDomainReads> provider) {
    this.provider = provider;
  }

  private ManagedDomainReads reads() {
    var r = provider.getIfAvailable();
    if (r == null) throw io.grpc.Status.UNAVAILABLE.asRuntimeException();
    return r;
  }

  private static <T> Mono<T> remoteErrors(Mono<T> work) {
    return work.onErrorMap(
            java.util.concurrent.TimeoutException.class,
            e ->
                io.grpc.Status.DEADLINE_EXCEEDED
                    .withDescription("Account deletion outcome unknown")
                    .asRuntimeException(
                        mapper.GrpcErrorDetails.encode(
                            java.util.Map.of(
                                "code", "DEPENDENCY_UNAVAILABLE", "outcome", "UNKNOWN"))))
        .onErrorMap(
            e -> io.grpc.Status.fromThrowable(e).getCode() == io.grpc.Status.Code.UNIMPLEMENTED,
            e ->
                io.grpc.Status.UNAVAILABLE
                    .withDescription("Account deletion unavailable")
                    .asRuntimeException(
                        mapper.GrpcErrorDetails.encode(
                            java.util.Map.of(
                                "code", "DEPENDENCY_UNAVAILABLE", "outcome", "UNKNOWN"))));
  }

  public Mono<AccountDeletionPrerequisites> prerequisites(String bearer) {
    return Mono.defer(
        () -> {
          var r = reads();
          return remoteErrors(
              r.service(
                  "ACCOUNT_SECURITY",
                  "auth-service",
                  AccountDeletionServiceGrpc.getPrerequisitesMethod().getFullMethodName(),
                  "getAccountDeletionPrerequisites",
                  null,
                  Set.of("account-security:read"),
                  c ->
                      AccountDeletionReadRequest.newBuilder()
                          .setContext(c)
                          .setBearer(bearer)
                          .build(),
                  (q, a) ->
                      ReactorAccountDeletionServiceGrpc.newReactorStub(r.channel("auth-service"))
                          .withDeadlineAfter(15, TimeUnit.SECONDS)
                          .withInterceptors(a)
                          .prerequisites(q)));
        });
  }

  public Mono<AccountDeletionChallenge> start(
      String bearer, String channel, String ip, MutationOptions mutation) {
    return Mono.defer(
        () -> {
          var r = reads();
          return remoteErrors(
              r.service(
                  "ACCOUNT_SECURITY",
                  "auth-service",
                  AccountDeletionServiceGrpc.getStartMethod().getFullMethodName(),
                  "createAccountDeletionChallenge",
                  null,
                  Set.of("account-security:write"),
                  c ->
                      AccountDeletionStartRequest.newBuilder()
                          .setContext(c)
                          .setBearer(bearer)
                          .setChannel(channel)
                          .setClientAddress(ip)
                          .setMutation(mutation)
                          .build(),
                  (q, a) ->
                      ReactorAccountDeletionServiceGrpc.newReactorStub(r.channel("auth-service"))
                          .withDeadlineAfter(15, TimeUnit.SECONDS)
                          .withInterceptors(a)
                          .start(q)));
        });
  }

  public Mono<Operation> confirm(
      String bearer, String challenge, String code, MutationOptions mutation) {
    return Mono.defer(
        () -> {
          var r = reads();
          return remoteErrors(
              r.service(
                  "ACCOUNT_SECURITY",
                  "auth-service",
                  AccountDeletionServiceGrpc.getConfirmMethod().getFullMethodName(),
                  "deleteAccount",
                  null,
                  Set.of("account-security:write"),
                  c ->
                      AccountDeletionConfirmRequest.newBuilder()
                          .setContext(c)
                          .setBearer(bearer)
                          .setChallengeId(challenge)
                          .setCode(code)
                          .setConfirmed(true)
                          .setMutation(mutation)
                          .build(),
                  (q, a) ->
                      ReactorAccountDeletionServiceGrpc.newReactorStub(r.channel("auth-service"))
                          .withDeadlineAfter(30, TimeUnit.SECONDS)
                          .withInterceptors(a)
                          .confirm(q)));
        });
  }
}
