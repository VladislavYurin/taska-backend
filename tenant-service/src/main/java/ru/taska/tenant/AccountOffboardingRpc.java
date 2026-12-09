package ru.taska.tenant;

import io.r2dbc.spi.ConnectionFactory;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.security.tenant.*;

@GrpcService
public class AccountOffboardingRpc
    extends ReactorAccountOffboardingServiceGrpc.AccountOffboardingServiceImplBase {
  private final DatabaseClient db;
  private final TransactionalOperator tx;

  public AccountOffboardingRpc(ConnectionFactory factory) {
    db = DatabaseClient.create(factory);
    tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
  }

  private Mono<AccountDeletionPrerequisites> run(
      AccountOffboardingRequest q, String action, String function) {
    UUID user = TenantRegistryService.uuid(q.getUserId());
    boolean read = function.equals("account_deletion_prerequisites");
    UUID operation = read ? null : TenantRegistryService.uuid(q.getOperationId());
    if (!q.getUnknownFields().asMap().isEmpty())
      return Mono.error(
          TenantRegistryService.fail(
              ru.taska.exception.DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED"));
    return AccountSecurityAuthority.require("auth-service", action, "account-security:offboard")
        .then(
            tx.transactional(
                db.sql("SELECT set_config('app.account_deletion_actor',:u,true)")
                    .bind("u", user.toString())
                    .fetch()
                    .one()
                    .then(
                        Mono.defer(
                            () -> {
                              var s =
                                  db.sql(
                                          "SELECT taska."
                                              + function
                                              + "(:u"
                                              + (read ? "" : ",:o")
                                              + ")::text AS result")
                                      .bind("u", user);
                              if (!read) s = s.bind("o", operation);
                              return s.map(
                                      (r, m) ->
                                          AccountDeletionPrerequisites.newBuilder()
                                              .setJson(
                                                  function.equals("release_account_admission")
                                                      ? "{}"
                                                      : r.get("result", String.class))
                                              .build())
                                  .one();
                            }))));
  }

  private <T> Mono<T> safe(Mono<T> m) {
    return RpcContextBridge.inbound(m)
        .onErrorMap(
            ru.taska.exception.DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }

  public Mono<AccountDeletionPrerequisites> prerequisites(Mono<AccountOffboardingRequest> q) {
    return safe(
        q.flatMap(
            r -> run(r, "getAccountOffboardingPrerequisites", "account_deletion_prerequisites")));
  }

  public Mono<AccountDeletionPrerequisites> closeAdmission(Mono<AccountOffboardingRequest> q) {
    return safe(q.flatMap(r -> run(r, "closeAccountAdmission", "close_account_admission")));
  }

  public Mono<com.google.protobuf.Empty> releaseAdmission(Mono<AccountOffboardingRequest> q) {
    return safe(
        q.flatMap(r -> run(r, "releaseAccountAdmission", "release_account_admission"))
            .thenReturn(com.google.protobuf.Empty.getDefaultInstance()));
  }
}
