package ru.taska.billing;

import mapper.GrpcExceptionMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.exception.DomainException;
import ru.taska.security.tenant.RpcContextBridge;

@Service
public final class WireReceiptGrpc
    extends ReactorWireReceiptServiceGrpc.WireReceiptServiceImplBase {
  private final WireReceipts wires;

  public WireReceiptGrpc(WireReceipts wires) {
    this.wires = wires;
  }

  @Override
  public Mono<PaymentFactPage> listWireReceipts(Mono<ListWireReceiptsRpcRequest> request) {
    return inbound(request.flatMap(wires::list));
  }

  @Override
  public Mono<UnmatchedWireReceiptPage> listUnmatchedWireReceipts(
      Mono<ListUnmatchedWireReceiptsRpcRequest> request) {
    return inbound(request.flatMap(wires::unmatched));
  }

  @Override
  public Mono<UnmatchedWireReceipt> recordUnmatchedWireReceipt(
      Mono<RecordUnmatchedWireReceiptRpcRequest> request) {
    return inbound(request.flatMap(wires::unknown));
  }

  @Override
  public Mono<PaymentFact> assignUnmatchedWireReceipt(
      Mono<AssignUnmatchedWireReceiptRpcRequest> request) {
    return inbound(request.flatMap(wires::assign));
  }

  @Override
  public Mono<PaymentFact> recordWireReceipt(Mono<RecordWireReceiptRpcRequest> request) {
    return inbound(request.flatMap(wires::record));
  }

  @Override
  public Mono<Refund> returnUnallocatedReceipt(Mono<ReturnUnallocatedReceiptRpcRequest> request) {
    return inbound(request.flatMap(wires::returnExcess));
  }

  @Override
  public Mono<WireReconciliationResult> confirmWireReceipt(
      Mono<ConfirmWireReceiptRpcRequest> request) {
    return inbound(request.flatMap(wires::confirm));
  }

  @Override
  public Mono<FinancialEvidenceRefinement> appendWireEvidenceRefinement(
      Mono<AppendWireEvidenceRefinementRpcRequest> request) {
    return inbound(request.flatMap(wires::refine));
  }

  private static <T> Mono<T> inbound(Mono<T> work) {
    return RpcContextBridge.inbound(work)
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
