package ru.taska.transport.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.Message;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import ru.taska.api.issue.v1.AddIssueCommentRequest;
import ru.taska.api.issue.v1.AddIssueCommentRequestBody;
import ru.taska.api.issue.v1.AddIssueWorklogRequest;
import ru.taska.api.issue.v1.DeleteIssueCommentRequest;
import ru.taska.api.issue.v1.DeleteIssueWorklogRequest;
import ru.taska.api.issue.v1.ListIssueCommentsRequest;
import ru.taska.api.issue.v1.ListIssueWorklogsRequest;
import ru.taska.api.issue.v1.UpdateIssueCommentRequest;
import ru.taska.api.issue.v1.UpdateIssueWorklogRequest;

/** Вложенный проект и условия мутации не теряются между REST и подписанным RPC. */
class IssueSubresourceScopeTest {
  @Test
  void allSubresourceMessagesCarryScopeWithoutChangingActorOrContent() {
    String project = UUID.randomUUID().toString();
    var scope = new IssueSubresourceScope(project, 3, "owned-key");
    var original =
        AddIssueCommentRequest.newBuilder()
            .setBody(
                AddIssueCommentRequestBody.newBuilder()
                    .setIssueId("issue")
                    .setAuthorUserId("actor")
                    .setBody("Свободный текст"))
            .build();
    for (Message request :
        List.of(
            original,
            UpdateIssueCommentRequest.getDefaultInstance(),
            DeleteIssueCommentRequest.getDefaultInstance(),
            ListIssueCommentsRequest.getDefaultInstance(),
            AddIssueWorklogRequest.getDefaultInstance(),
            UpdateIssueWorklogRequest.getDefaultInstance(),
            DeleteIssueWorklogRequest.getDefaultInstance(),
            ListIssueWorklogsRequest.getDefaultInstance())) {
      var scoped = scope.bind(request);
      var body = (Message) scoped.getField(scoped.getDescriptorForType().findFieldByName("body"));
      assertEquals(
          project, body.getField(body.getDescriptorForType().findFieldByName("project_id")));
      var key = body.getDescriptorForType().findFieldByName("idempotency_key");
      if (key != null) {
        assertEquals("owned-key", body.getField(key));
        assertEquals(
            3, body.getField(body.getDescriptorForType().findFieldByName("expected_version")));
      }
    }
    var bound = scope.bind(original);
    assertEquals("actor", bound.getBody().getAuthorUserId());
    assertEquals("Свободный текст", bound.getBody().getBody());
    assertEquals("issue", bound.getBody().getIssueId());
  }

  @Test
  void explicitHeadersAndFallbackArePreservedAndInvalidVersionsRejected() {
    UUID project = UUID.randomUUID();
    var exchange =
        MockServerWebExchange.from(
            MockServerHttpRequest.put("/")
                .header("If-Match", "\"2\"")
                .header("Idempotency-Key", "repeat"));
    assertEquals(
        new IssueSubresourceScope(project.toString(), 2, "repeat"),
        IssueSubresourceScope.from(project, exchange, "fallback", true));
    assertEquals(
        "fallback",
        IssueSubresourceScope.from(
                project, MockServerWebExchange.from(MockServerHttpRequest.get("/")), "fallback", true)
            .key());
    for (String match : List.of("0", "-1", "W/\"2\"", "2147483648", "*")) {
      var invalid =
          MockServerWebExchange.from(MockServerHttpRequest.put("/").header("If-Match", match));
      assertThrows(
          ResponseStatusException.class,
          () -> IssueSubresourceScope.from(project, invalid, "fallback", true));
    }
  }

  @Test
  void mutationRequiresExplicitStableKey() {
    UUID project = UUID.randomUUID();
    for (String method : List.of("POST", "PUT", "DELETE")) {
      var exchange =
          MockServerWebExchange.from(
              MockServerHttpRequest.method(
                  org.springframework.http.HttpMethod.valueOf(method), "/"));
      var error =
          assertThrows(
              ResponseStatusException.class,
              () -> IssueSubresourceScope.from(project, exchange, "random-request-id", true));
      assertEquals("IDEMPOTENCY_KEY_REQUIRED", error.getReason());
    }
  }
  @Test
  void classicMutationsPreserveClientsWithoutAKey() {
    UUID project = UUID.randomUUID();
    for (String method : List.of("POST", "PUT", "DELETE")) {
      var exchange = MockServerWebExchange.from(MockServerHttpRequest.method(
          org.springframework.http.HttpMethod.valueOf(method), "/"));
      assertEquals("classic-request-id",
          IssueSubresourceScope.from(project, exchange, "classic-request-id", false).key());
      var keyed = MockServerWebExchange.from(MockServerHttpRequest.method(
          org.springframework.http.HttpMethod.valueOf(method), "/").header("Idempotency-Key", "explicit-key"));
      assertEquals("explicit-key",
          IssueSubresourceScope.from(project, keyed, "classic-request-id", false).key());
    }
  }

}
