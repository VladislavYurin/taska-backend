import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.RequestContext;
import ru.taska.api.b2b.v1.TrustedTenantContext;
import ru.taska.api.common.v1.Header;
import ru.taska.api.project.v1.ProjectServiceGrpc;
import ru.taska.api.project.v1.UpdateProjectRequest;
import ru.taska.api.project.v1.UpdateProjectRequestBody;
import ru.taska.api.registry.v1.IssueTypeDeletionKey;
import ru.taska.api.registry.v1.IssueTypeIssueMigrationGrpc;
import ru.taska.api.registry.v1.IssueTypeMoveState;
import ru.taska.api.registry.v1.IssueTypeWorkflowReservationGrpc;
import ru.taska.api.registry.v1.ProjectTypeOperationsGrpc;
import ru.taska.api.registry.v1.TypeOperationKey;
import ru.taska.api.registry.v1.TypeOperationState;
import ru.taska.api.registry.v1.WorkflowCreatedTypeBindingGrpc;
import ru.taska.api.workflow.v1.IssueValidateSnapshot;
import ru.taska.api.workflow.v1.ValidateTransitionRequest;
import ru.taska.api.workflow.v1.ValidateTransitionRequestBody;
import ru.taska.api.workflow.v1.WorkflowMutationRequest;
import ru.taska.api.workflow.v1.WorkflowServiceGrpc;
import ru.taska.security.tenant.FileMtlsRpcChannels;
import ru.taska.security.tenant.ManagedRpcTrust;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.RpcControlClient;
import ru.taska.security.tenant.RpcRoutePolicies;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Прямые подписанные RPC только к собственным fixtures: REST guard не участвует. */
public class ProjectWorkflowCapabilitiesProbe {
  private final JsonNode input;
  private final RpcContextSecurity security;
  private final ManagedChannel authChannel;
  private final ManagedChannel projectChannel;
  private final ManagedChannel workflowChannel;
  private final ManagedChannel issueChannel;
  private final RpcControlClient auth;

  ProjectWorkflowCapabilitiesProbe(Path parameters) throws Exception {
    input = JsonMapper.builder().build().readTree(Files.readAllBytes(parameters));
    Path material = Path.of(value("material"));
    Path identity = material.resolve("api-gateway");
    var channels =
        new FileMtlsRpcChannels(
            identity.resolve("ca.crt"),
            identity.resolve("tls.crt"),
            identity.resolve("tls.key"),
            "test");
    authChannel = channels.create("localhost", input.path("authPort").asInt(), "auth-service");
    projectChannel =
        channels.create("localhost", input.path("projectPort").asInt(), "project-service");
    workflowChannel =
        channels.create("localhost", input.path("workflowPort").asInt(), "workflow-service");
    issueChannel =
        input.hasNonNull("issuePort")
            ? channels.create("localhost", input.path("issuePort").asInt(), "issue-service")
            : null;
    auth = new RpcControlClient(authChannel);
    var trust =
        new ManagedRpcTrust(
            material.resolve("public/trust.json"),
            identity.resolve("active.signing.json"),
            "api-gateway",
            "test",
            Clock.systemUTC());
    security =
        new RpcContextSecurity(
            "api-gateway",
            Clock.systemUTC(),
            trust,
            (issuer, jti, until) -> auth.consume("api-gateway", issuer, jti, until),
            (context, rpc, policy) ->
                trust.allowed(context, rpc, policy)
                    ? auth.allowed(context, rpc, policy)
                    : Mono.just(false),
            (issuer, kid, fingerprint) -> auth.currentKey("api-gateway", issuer, kid, fingerprint));
  }

  private String value(String key) {
    return input.path(key).asText();
  }

  private RequestContext context(String audience, String action) {
    var now = Instant.now();
    return RequestContext.newBuilder()
        .setHeader(Header.newBuilder().setRequestId(UUID.randomUUID().toString()))
        .setContext(
            TrustedTenantContext.newBuilder()
                .setContextVersion(1)
                .setCredentialKind(CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                .setActorUserId(value("actor"))
                .setActorGeneration("1")
                .setMembershipGeneration(input.path("membershipGeneration").asText("1"))
                .setTenantId(value("tenant"))
                .setCredentialId(value("credential"))
                .setSessionId(value("credential"))
                .addScopes("read")
                .addScopes("write")
                .setIssuerService("api-gateway")
                .setAudienceService(audience)
                .setAction(action)
                .setIssuedAt(now.toString())
                .setExpiresAt(now.plusSeconds(30).toString())
                .setAssertionId(UUID.randomUUID().toString()))
        .build();
  }

  private <Q extends Message, R> R call(
      ManagedChannel channel,
      MethodDescriptor<Q, R> method,
      String audience,
      String action,
      Function<RequestContext, Q> build) {
    var rpc = method.getFullMethodName();
    var policy = RpcRoutePolicies.all().get(rpc).policy();
    var c = context(audience, action);
    var request = build.apply(c);
    var parent = security.authorize(c, rpc, policy).block(Duration.ofSeconds(10));
    var assertion = security.sign(parent, request, rpc, policy).block(Duration.ofSeconds(10));
    var metadata = new Metadata();
    metadata.put(Metadata.Key.of("x-taska-context", Metadata.ASCII_STRING_MARSHALLER), assertion);
    return ClientCalls.blockingUnaryCall(
        ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(metadata)),
        method,
        CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS),
        request);
  }

  private static void denied(Runnable work) {
    try {
      work.run();
      throw new IllegalStateException("Прямой RPC обошёл доменный guard");
    } catch (StatusRuntimeException error) {
      if (error.getStatus().getCode() != Status.Code.PERMISSION_DENIED)
        throw new IllegalStateException(
            "Неожиданный статус отказа прямого RPC: " + error.getStatus().getCode());
    }
  }

  void run() {
    if (value("mode").equals("creation-late")) {
      var cancelled =
          call(
              workflowChannel,
              WorkflowCreatedTypeBindingGrpc.getApplyMethod(),
              "workflow-service",
              "apply",
              c ->
                  TypeOperationKey.newBuilder()
                      .setContext(c)
                      .setHeader(c.getHeader())
                      .setProjectId(value("project"))
                      .setOperationId(value("operation"))
                      .build());
      if (cancelled.getOutcome().getState() != TypeOperationState.TYPE_OPERATION_STATE_CANCELLED)
        throw new IllegalStateException("Поздний binding Apply изменил отменённое создание");
      System.out.println("{\"directDomainGuard\":\"PASS\"}");
      return;
    }
    if (value("mode").equals("type-late")) {
      try {
        call(
            workflowChannel,
            IssueTypeWorkflowReservationGrpc.getReserveMethod(),
            "workflow-service",
            "reserve",
            c ->
                IssueTypeDeletionKey.newBuilder()
                    .setContext(c)
                    .setHeader(c.getHeader())
                    .setProjectId(value("project"))
                    .setOperationId(value("operation"))
                    .build());
        throw new IllegalStateException("Поздний Reserve открыл закрытую операцию");
      } catch (StatusRuntimeException error) {
        if (error.getStatus().getCode() != Status.Code.ABORTED)
          throw new IllegalStateException(
              "Неверный отказ позднего Reserve: " + error.getStatus().getCode());
      }
      var cancelled =
          call(
              issueChannel,
              IssueTypeIssueMigrationGrpc.getApplyMethod(),
              "issue-service",
              "apply",
              c ->
                  IssueTypeDeletionKey.newBuilder()
                      .setContext(c)
                      .setHeader(c.getHeader())
                      .setProjectId(value("project"))
                      .setOperationId(value("operation"))
                      .build());
      if (cancelled.getState() != IssueTypeMoveState.ISSUE_TYPE_MOVE_STATE_CANCELLED)
        throw new IllegalStateException("Поздний Apply изменил отменённую операцию");
      denied(
          () ->
              call(
                  projectChannel,
                  ProjectTypeOperationsGrpc.getRecoverMethod(),
                  "project-service",
                  "recoverProjectTypeOperation",
                  c ->
                      TypeOperationKey.newBuilder()
                          .setContext(c)
                          .setHeader(c.getHeader())
                          .setProjectId(value("project"))
                          .setOperationId(value("operation"))
                          .build()));
      System.out.println("{\"directDomainGuard\":\"PASS\"}");
      return;
    }
    if (value("mode").equals("financial")) {
      denied(
          () ->
              call(
                  projectChannel,
                  ProjectServiceGrpc.getUpdateProjectMethod(),
                  "project-service",
                  "updateProject",
                  c ->
                      UpdateProjectRequest.newBuilder()
                          .setHeader(c.getHeader())
                          .setContext(c)
                          .setBody(
                              UpdateProjectRequestBody.newBuilder()
                                  .setActorUserId(value("actor"))
                                  .setProjectId(value("project"))
                                  .setName("Запрещённое изменение"))
                          .build()));
    }
    denied(
        () ->
            call(
                workflowChannel,
                WorkflowServiceGrpc.getUpdateWorkflowMethod(),
                "workflow-service",
                "updateWorkflow",
                c ->
                    WorkflowMutationRequest.newBuilder()
                        .setHeader(c.getHeader())
                        .setContext(c)
                        .setActorUserId(value("actor"))
                        .setProjectId(value("project"))
                        .setWorkflowId(value("workflow"))
                        .setName("Запрещённая конфигурация")
                        .build()));
    if (value("mode").equals("flags")) {
      var response =
          call(
              workflowChannel,
              WorkflowServiceGrpc.getValidateTransitionMethod(),
              "workflow-service",
              "validateTransition",
              c ->
                  ValidateTransitionRequest.newBuilder()
                      .setHeader(c.getHeader())
                      .setContext(c)
                      .setBody(
                          ValidateTransitionRequestBody.newBuilder()
                              .setActorUserId(value("actor"))
                              .setTransitionId(value("transition"))
                              .setIssueSnapshot(
                                  IssueValidateSnapshot.newBuilder()
                                      .setProjectId(value("project"))
                                      .setIssueId(value("issue"))
                                      .setIssueTypeKey("TASK")
                                      .setStatusKey(value("status"))))
                      .build());
      if (!response.getBody().getIsValid())
        throw new IllegalStateException("Флаг выключил существующий граф");
    }
    System.out.println("{\"directDomainGuard\":\"PASS\"}");
  }

  public static void main(String[] args) throws Exception {
    var probe = new ProjectWorkflowCapabilitiesProbe(Path.of(args[0]));
    try {
      probe.run();
    } finally {
      probe.projectChannel.shutdownNow();
      probe.workflowChannel.shutdownNow();
      if (probe.issueChannel != null) probe.issueChannel.shutdownNow();
      probe.auth.close();
    }
  }
}
