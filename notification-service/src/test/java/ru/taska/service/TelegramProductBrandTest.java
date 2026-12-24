package ru.taska.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.brand.ProductBrand;
import ru.taska.config.props.TelegramProperties;
import tools.jackson.databind.ObjectMapper;

class TelegramProductBrandTest {
  @Test
  @SuppressWarnings("unchecked")
  void authenticatedHelpUsesTheSharedNameAndKeepsTheReplyIdentity() {
    var db = mock(DatabaseClient.class);
    var query = mock(DatabaseClient.GenericExecuteSpec.class);
    var result = mock(org.springframework.r2dbc.core.FetchSpec.class);
    var transaction = mock(TransactionalOperator.class);
    when(db.sql(anyString())).thenReturn(query);
    when(query.bind(anyString(), any())).thenReturn(query);
    when(query.fetch()).thenReturn(result);
    when(result.rowsUpdated()).thenReturn(Mono.just(1L));
    when(transaction.transactional(any(Mono.class))).thenAnswer(i -> i.getArgument(0));
    var properties = new TelegramProperties();
    properties.setEnabled(true);
    properties.setBotUsername("OwnedBot");
    properties.setWebhookSecret("owned-webhook-only");
    var service = new TelegramUpdateService(db, transaction, mock(NotificationSettingsService.class),
        properties, new ObjectMapper(), new ProductBrand("A&B 10%"));
    String update = "{\"update_id\":42,\"message\":{\"from\":{\"id\":123},\"chat\":{\"id\":123,\"type\":\"private\"},\"text\":\"/help\"}}";
    StepVerifier.create(service.process("wrong", update)).expectErrorSatisfies(e ->
        assertThat(e.getMessage()).isEqualTo("Invalid Telegram webhook credentials")).verify();
    verifyNoInteractions(db);
    service.process("owned-webhook-only", update).block();
    verify(query).bind("key", "reply:OwnedBot:42");
    verify(query).bind("text", "Connect this bot from A&B 10%: Settings → My profile → Notifications → Connect Telegram. Use /stop to disconnect.");
  }
}
