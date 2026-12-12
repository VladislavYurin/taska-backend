package ru.taska.billing;

import mapper.GrpcExceptionMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public final class SettlementCasesGrpc
    extends ReactorSettlementCasesServiceGrpc.SettlementCasesServiceImplBase {
  private final SettlementCases cases;

  public SettlementCasesGrpc(SettlementCases cases) {
    this.cases = cases;
  }

  @Override
  public Mono<SettlementCasesPage> listSettlementCases(Mono<ListSettlementCasesRequest> request) {
    return inbound(request.flatMap(cases::list));
  }

  @Override
  public Mono<SettlementCaseView> manageSettlementCase(Mono<ManageSettlementCaseRequest> request) {
    return inbound(request.flatMap(cases::manage));
  }

  private static <T> Mono<T> inbound(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
