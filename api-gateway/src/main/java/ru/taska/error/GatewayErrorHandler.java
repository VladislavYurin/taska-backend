package ru.taska.error;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import mapper.GrpcErrorDetails;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import ru.taska.domain.dto.RestErrorResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class GatewayErrorHandler {

  private final ObjectMapper objectMapper;
  private final RestErrorMapper restErrorMapper;

  private static final String REQUEST_ID = "X-Request-Id";

  @org.springframework.beans.factory.annotation.Value("${taska.rpc.context.enabled:false}")
  private boolean trustedEnabled;

  public Mono<Void> handleError(ServerWebExchange exchange, Throwable error, String requestId) {
    HttpStatus httpStatus;
    String code;
    Status.Code transportCode = null;
    String message;
    Map<String, String> details = Map.of();

    // grpc ошибка пришедшая из другого сервиса
    if (error instanceof ru.taska.filter.AdmissionRejected refusal) {
      httpStatus = HttpStatus.TOO_MANY_REQUESTS;
      code = "RATE_LIMITED";
      message = refusal.getMessage();
      details = Map.of("code", code, "retryAfterSeconds", Integer.toString(refusal.retryAfter()));
    } else if (error instanceof StatusRuntimeException grpcEx) {
      Status grpcStatus = grpcEx.getStatus();
      details = GrpcErrorDetails.decode(grpcEx.getTrailers());
      transportCode = grpcStatus.getCode();
      code = grpcStatus.getCode().name();
      message = grpcStatus.getDescription() != null ? grpcStatus.getDescription() : code;
      httpStatus = restErrorMapper.mapGrpcCodeToHttpStatus(grpcStatus.getCode());
      log.warn("[{}] gRPC error: {} - {}", requestId, code, message);
      // The shared validators also run in the gateway before making a gRPC call.
    } else if (error instanceof ru.taska.exception.DomainException domainEx) {
      code = domainEx.getStatus().name();
      transportCode = Status.Code.valueOf(code);
      details = domainEx.getDetails();
      message = domainEx.getMessage();
      httpStatus = restErrorMapper.mapGrpcCodeToHttpStatus(Status.Code.valueOf(code));
      log.warn("[{}] Validation error: {} - {}", requestId, code, message);
      // http ошибка из BearerTokenExtractor
    } else if (error instanceof ResponseStatusException rse) {
      httpStatus = HttpStatus.resolve(rse.getStatusCode().value());
      if (httpStatus == null) {
        httpStatus = HttpStatus.INTERNAL_SERVER_ERROR;
      }
      code = httpStatus.name();
      message = rse.getReason() != null ? rse.getReason() : httpStatus.getReasonPhrase();
      log.warn("[{}] Request error: {} - {}", requestId, code, message);
      // непредвиденная ошибка
    } else {
      httpStatus = HttpStatus.INTERNAL_SERVER_ERROR;
      code = "INTERNAL";
      message = "Internal server error";
      log.error("[{}] Unexpected error: {}", requestId, error.getMessage());
    }

    boolean uploadDependency =
        trustedEnabled && RestErrorContract.isUploadDependencyError(exchange, transportCode);
    if (uploadDependency) {
      details = Map.of("code", "DEPENDENCY_UNAVAILABLE");
      message = "Dependency unavailable";
    }
    String reason = details.getOrDefault("code", details.get("reason"));
    if (reason != null && !reason.matches("[A-Z][A-Z0-9_]{1,79}")) reason = null;
    boolean problem =
        trustedEnabled
            && (uploadDependency || RestErrorContract.usesProblemContract(exchange, details));
    if (trustedEnabled && reason != null && !details.containsKey("code")) {
      details = new java.util.LinkedHashMap<>(details);
      details.put("code", reason);
    }
    if (problem) {
      if (reason != null) code = reason;
      else if (transportCode != null) code = restErrorMapper.problemCode(transportCode);
      else if (httpStatus == HttpStatus.UNAUTHORIZED) code = "AUTHENTICATION_REQUIRED";
      else if (httpStatus == HttpStatus.FORBIDDEN) code = "SCOPE_DENIED";
      if (transportCode != null) httpStatus = restErrorMapper.problemStatus(transportCode, code);
      if (RestErrorContract.isIssueCreationQuota(exchange, details.get("code")))
        httpStatus = "QUOTA_EXCEEDED".equals(code)
            ? HttpStatus.UNPROCESSABLE_ENTITY : HttpStatus.FORBIDDEN;
      if (transportCode == Status.Code.DEADLINE_EXCEEDED
          && (RestErrorContract.isAccountDeletionMutation(exchange)
              || RestErrorContract.isAccountEmailChangeMutation(exchange)))
        httpStatus = HttpStatus.GATEWAY_TIMEOUT;
    }
    if (problem && !details.containsKey("code")) {
      details = new java.util.LinkedHashMap<>(details);
      details.put("code", code);
    }
    if (problem
        && (httpStatus == HttpStatus.SERVICE_UNAVAILABLE
            || httpStatus == HttpStatus.GATEWAY_TIMEOUT)
        && RestErrorContract.isAccountDeletion(exchange)) {
      details = new java.util.LinkedHashMap<>(details);
      if (!java.util.Set.of("UNKNOWN", "NOT_APPLIED").contains(details.getOrDefault("outcome", "")))
        details.put("outcome", "POLICY_NOT_CONFIGURED".equals(code) ? "NOT_APPLIED" : "UNKNOWN");
    }
    RestErrorResponse errorResponse = new RestErrorResponse(code, message);
    errorResponse.setRequestId(requestId);
    String restriction = details.get("reason");
    if ("RESEND_LIMIT".equals(restriction)) restriction = null;
    if (restriction != null && !restriction.matches("[A-Z][A-Z0-9_]{1,79}")) restriction = null;
    var reasons = restriction == null ? java.util.List.<String>of() : java.util.List.of(restriction);
    if (problem && "READ_ONLY".equals(code) && details.containsKey("reasons")) {
      var codes = details.get("reasons").split(",", -1);
      if (codes.length <= 10 && java.util.Arrays.stream(codes)
          .allMatch(value -> value.matches("[A-Z][A-Z0-9_]{1,79}"))) {
        reasons = java.util.Arrays.stream(codes).distinct().toList();
      }
    }
    errorResponse.setReasons(reasons);
    if (problem) {
      errorResponse.setStatus(httpStatus.value());
      errorResponse.setTitle(httpStatus.getReasonPhrase());
    }
    errorResponse.setDetails(details.isEmpty() ? null : details);
    String field = details.get("field");
    if (problem
        && "VALIDATION_FAILED".equals(code)
        && field != null
        && field.matches("[A-Za-z][A-Za-z0-9._-]{0,199}")) {
      String violation = details.getOrDefault("violation", "INVALID_VALUE");
      String violationMessage =
          switch (violation) {
            case "REQUIRED" -> "This field is required";
            case "FORMAT" -> "Invalid format";
            case "MISMATCH" -> "The value does not match";
            case "REAUTH_REQUIRED" -> "Sign in again to continue";
            default -> "Invalid value";
          };
      if (!java.util.Set.of("REQUIRED", "FORMAT", "MISMATCH", "REAUTH_REQUIRED")
          .contains(violation)) violation = "INVALID_VALUE";
      errorResponse.setViolations(
          java.util.List.of(
              new ru.taska.domain.dto.FieldViolation(field, violation, violationMessage)));
    }

    if ("TASK_LIFETIME".equals(details.get("quotaKind"))) {
      try {
        long limit = Long.parseLong(details.getOrDefault("quotaLimit", "-1"));
        long used = Long.parseLong(details.getOrDefault("quotaUsed", "-1"));
        if (limit >= 0 && used >= 0) {
          var quota = new ru.taska.domain.dto.QuotaErrorDto();
          quota.setKind("TASK_LIFETIME");
          quota.setLimit(limit);
          quota.setUsed(used);
          errorResponse.setQuota(quota);
        }
      } catch (NumberFormatException ignored) {
        // Некорректная необязательная диагностика не должна подменять исходную доменную ошибку.
      }
    }

    var response = exchange.getResponse();
    response.setStatusCode(httpStatus);
    response
        .getHeaders()
        .setContentType(problem ? MediaType.APPLICATION_PROBLEM_JSON : MediaType.APPLICATION_JSON);
    response.getHeaders().set(REQUEST_ID, requestId);
    String retryAfter = details.get("retryAfterSeconds");
    if (httpStatus == HttpStatus.TOO_MANY_REQUESTS
        && retryAfter != null
        && retryAfter.matches("[1-9][0-9]{0,5}")) {
      response.getHeaders().set(org.springframework.http.HttpHeaders.RETRY_AFTER, retryAfter);
    }

    try {
      byte[] body = objectMapper.writeValueAsBytes(errorResponse);
      DataBuffer buffer = response.bufferFactory().wrap(body);
      return response.writeWith(Mono.just(buffer));
    } catch (JacksonException e) {
      log.error("[{}] Failed to serialize error response: {}", requestId, e.getMessage());
      return Mono.error(e);
    }
  }
}
