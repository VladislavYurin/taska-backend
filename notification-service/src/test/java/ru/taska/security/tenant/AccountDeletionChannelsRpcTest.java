package ru.taska.security.tenant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.grpc.Context;
import java.util.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.config.props.TelegramProperties;
import ru.taska.notificationstorage.*;

class AccountDeletionChannelsRpcTest {
  final UUID user = UUID.randomUUID();
  final NativeDeliveryStore store = mock(NativeDeliveryStore.class);
  final TelegramProperties telegram = new TelegramProperties();

  AccountDeletionChannels read(String host, String from) throws Exception {
    var claims =
        TrustedTenantContext.newBuilder()
            .setCredentialKind(CredentialKind.CREDENTIAL_KIND_SERVICE)
            .setIssuerService("auth-service")
            .setServiceIdentity("auth-service")
            .setServicePurpose("ACCOUNT_SECURITY")
            .setAction("getAccountDeletionChannels")
            .addScopes("account-security:channels")
            .build();
    var context =
        new VerifiedTenantContext(
            null,
            null,
            UUID.randomUUID().toString(),
            claims.getAction(),
            Set.copyOf(claims.getScopesList()),
            RequestContext.newBuilder().setContext(claims).build().toByteArray());
    var rpc = new AccountDeletionChannelsRpc(store, telegram, host, from);
    return Context.current()
        .withValue(RpcContextBridge.INBOUND, context)
        .call(
            () ->
                rpc.read(
                    Mono.just(
                        AccountDeletionChannelsRequest.newBuilder()
                            .setUserId(user.toString())
                            .build())))
        .block();
  }

  @Test
  void emptyAccountStillReportsActualMailConfiguration() throws Exception {
    when(store.destination(user)).thenReturn(Mono.empty());
    assertTrue(read("owned-smtp", "owned@harness.invalid").getEmailDeliveryReady());
    assertFalse(read("", "owned@harness.invalid").getEmailDeliveryReady());
    assertFalse(read("owned-smtp", "").getEmailDeliveryReady());
    assertFalse(read("owned-smtp", "invalid").getEmailDeliveryReady());
    assertFalse(read("owned-smtp", "owned@harness.invalid").getTelegramDeliveryReady());
  }

  @Test
  void telegramKeepsBindingProofWithoutLocalizedDestination() throws Exception {
    telegram.setEnabled(true);
    telegram.setBotUsername("owned_bot");
    when(store.destination(user))
        .thenReturn(
            Mono.just(
                new NativeDeliveryStore.Destination(
                    "private@harness.invalid", 123456L, 7L, "owned_bot", true)));
    var channels = read("owned-smtp", "owned@harness.invalid");
    assertTrue(channels.getTelegramDeliveryReady());
    assertEquals(1, channels.getChannelsCount());
    var channel = channels.getChannels(0);
    assertEquals("TELEGRAM", channel.getChannel());
    assertEquals("7", channel.getBindingVersion());
    assertEquals("", channel.getMaskedDestination());
    assertFalse(channels.getValidUntil().isBlank());
  }

  @Test
  void readinessDoesNotBypassServiceAuthority() {
    var rpc =
        new AccountDeletionChannelsRpc(store, telegram, "owned-smtp", "owned@harness.invalid");
    assertThrows(
        io.grpc.StatusRuntimeException.class,
        () ->
            rpc.read(
                    Mono.just(
                        AccountDeletionChannelsRequest.newBuilder()
                            .setUserId(user.toString())
                            .build()))
                .block());
    verifyNoInteractions(store);
  }
}
