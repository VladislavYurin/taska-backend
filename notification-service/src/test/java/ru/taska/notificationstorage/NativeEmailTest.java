package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.mail.internet.MimeMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.Test;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.web.util.HtmlUtils;
import reactor.core.publisher.Flux;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.config.EmailTemplateConfiguration;
import ru.taska.service.EmailMessageFactory;
import ru.taska.service.NativeEmail;
import ru.taska.testutil.EmailTestSupport;

class NativeEmailTest {
  private final ConcurrentLinkedQueue<MimeMessage> sent = new ConcurrentLinkedQueue<>();
  private final JavaMailSenderImpl mail = new JavaMailSenderImpl() {
    @Override public void send(MimeMessage message) { sent.add(message); }
  };
  private final EmailMessageFactory messages = new EmailMessageFactory(mail,
      new EmailTemplateConfiguration().emailTemplateEngine(), "https://app.example.test",
      "#1264ac", "", "sender@example.test", "Taska");
  private final NativeNetworkDelivery transport = new NativeNetworkDelivery(mail, null, messages);
  private static final Instant EXPIRY = Instant.parse("2035-09-10T09:30:58Z");
  private static final String LINK = "https://app.example.test/reset-password?token=sample_123";
  private static final String CODE = "01234567";

  private static final List<PrivateDeliveryPurpose> CONFIRMATIONS = List.of(
        PrivateDeliveryPurpose.ADMIN_LOGIN, PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT,
        PrivateDeliveryPurpose.CHANGE_EMAIL, PrivateDeliveryPurpose.OWNER_CONFIRMATION,
        PrivateDeliveryPurpose.DELETE_ACCOUNT, PrivateDeliveryPurpose.DELETE_TENANT, PrivateDeliveryPurpose.ACCOUNT_RECOVERY);

  private NativeDeliveryTransport.Message message(NativeEmail letter) {
    return NativeDeliveryTransport.Message.email(UUID.randomUUID(), null, "receiver@example.test",
        Instant.now().plusSeconds(30), letter);
  }

  private Map<String, String> render(NativeEmail letter) throws Exception {
    var delivery = message(letter);
    transport.send(delivery).block();
    var mime = sent.remove();
    var parts = EmailTestSupport.parts(mime);
    assertEquals(Set.of("text", "html"), parts.keySet());
    assertEquals(letter.title().formatted("Taska"), mime.getSubject());
    assertEquals("<" + delivery.delivery() + "@notifications.taska>", mime.getMessageID());
    assertEquals(List.of("receiver@example.test"), EmailTestSupport.recipients(mime));
    String html = parts.get("html");
    assertTrue(html.contains("#1264ac") && html.contains("prefers-color-scheme:dark"));
    assertTrue(html.contains("max-width:480px") && html.contains("Taska"));
    assertFalse(html.contains(" th:") || html.contains("example.invalid"));
    assertFalse(delivery.toString().contains(CODE) || letter.toString().contains(CODE));
    return parts;
  }

  @Test
  void everyConfirmationDisplaysOneCopyableCodeWithoutLinks() throws Exception {
    for (var purpose : CONFIRMATIONS) {
      var letter = NativeEmail.confirmation(purpose, CODE, EXPIRY);
      assertFalse(letter.title().contains(CODE));
      var parts = render(letter);
      for (String part : parts.values()) {
        assertEquals(2, part.split(CODE, -1).length);
        assertTrue(part.contains("10 Sep 2035, 09:30:58 UTC"));
        assertFalse(part.contains("href="));
      }
    }
  }

  @Test
  void previewsStayPrivateEvenWithShortNamesAndNoWorkspace() throws Exception {
    var factory = new EmailMessageFactory(mail, new EmailTemplateConfiguration().emailTemplateEngine(),
        "https://app.example.test", "#1264ac", "", "sender@example.test", "X");
    String to = "receiver@example.test";
    for (var purpose : CONFIRMATIONS) {
      assertPrivatePreview(factory.nativeMessage(mail.createMimeMessage(), to,
          NativeEmail.confirmation(purpose, CODE, EXPIRY)), CODE);
    }
    assertPrivatePreview(factory.signup(to, LINK, EXPIRY), LINK);
    assertPrivatePreview(factory.invitation(to, LINK, EXPIRY), LINK);
    for (var letter : List.of(NativeEmail.invitation("Y", LINK, EXPIRY), NativeEmail.recovery(LINK, EXPIRY))) {
      assertPrivatePreview(factory.nativeMessage(mail.createMimeMessage(), to, letter), LINK);
    }
  }

  private static void assertPrivatePreview(MimeMessage message, String secret) throws Exception {
    var parts = EmailTestSupport.parts(message);
    assertFalse(message.getSubject().contains(secret));
    // Clients may ignore the hidden preheader and build their snippet from visible text.
    String[] body = parts.get("html").split("<body[^>]*>", 2)[1].split("</div>", 2);
    assertFalse(HtmlUtils.htmlUnescape(body[0]).contains(secret));
    String visible = HtmlUtils.htmlUnescape(body[1].replaceAll("(?s)<!--.*?-->|<[^>]*>", " "));
    for (String part : List.of(parts.get("text"), visible)) {
      String normalized = part.replaceAll("(?U)\\s+", " ").strip();
      assertTrue(normalized.indexOf(secret) >= 160, "Action must be present after the preview");
      assertTrue(normalized.contains("10 Sep 2035, 09:30:58 UTC"));
    }
  }

  @Test
  void validatedActionsAndEscapedCompanyName() throws Exception {
    var invite = NativeEmail.invitation("North <b>& Co\nWest", "https://app.example.test/join?token=sample", EXPIRY);
    for (var letter : List.of(invite, NativeEmail.recovery(LINK, EXPIRY))) {
      var parts = render(letter);
      assertTrue(parts.get("text").contains(letter.url()));
      String html = parts.get("html");
      assertEquals(3, html.split(java.util.regex.Pattern.quote("href=\"" + letter.url() + "\""), -1).length);
      assertTrue(html.contains(letter.label()));
      if (letter == invite) {
        assertTrue(html.contains("North &lt;b&gt;&amp; Co West"));
        assertTrue(parts.get("text").contains("North <b>& Co West"));
      }
    }
    assertThrows(IllegalArgumentException.class, () -> NativeEmail.recovery("javascript:alert(1)", EXPIRY));
  }

  @Test
  void noticesHaveNoAccountActionsOrSecrets() throws Exception {
    for (var notice : NativeEmail.Notice.values()) {
      for (String part : render(notice.content()).values()) {
        assertFalse(part.contains("href=") || part.contains("https://") || part.contains("receiver@example.test"));
        assertFalse(part.contains("Expires") || part.contains(CODE) || part.contains("null"));
      }
    }
  }

  @Test
  void scopedEmailsEscapeCompanyAndOlderSourcesKeepNeutralCopy() throws Exception {
    String name = "North <b>& Co %s\nWest";
    for (var letter : List.of(
        NativeEmail.confirmation(PrivateDeliveryPurpose.DELETE_TENANT, CODE, EXPIRY, name),
        NativeEmail.confirmation(PrivateDeliveryPurpose.OWNER_CONFIRMATION, CODE, EXPIRY, name),
        NativeEmail.Notice.BILLING.content(name),
        NativeEmail.Notice.ACTIVITY.content(name))) {
      var parts = render(letter);
      assertTrue(parts.get("text").contains("North <b>& Co %s West"));
      assertTrue(parts.get("html").contains("North &lt;b&gt;&amp; Co %s West"));
      assertFalse(letter.toString().contains("North"));
    }

    for (var letter : List.of(
        NativeEmail.confirmation(PrivateDeliveryPurpose.DELETE_TENANT, CODE, EXPIRY, ""),
        NativeEmail.confirmation(PrivateDeliveryPurpose.DELETE_ACCOUNT, CODE, EXPIRY, name),
        NativeEmail.Notice.SECURITY.content(name),
        NativeEmail.Notice.BILLING.content(""))) {
      render(letter).values().forEach(part -> {
        assertFalse(part.contains("North"));
        assertFalse(part.contains("Company:"));
      });
    }
  }

  @Test
  void concurrentRecipientsAndRetryKeepTheRightCodeAndId() throws Exception {
    var jobs = new ArrayList<NativeDeliveryTransport.Message>();
    for (int i = 0; i < 6; i++)
      jobs.add(message(NativeEmail.confirmation(PrivateDeliveryPurpose.ADMIN_LOGIN, "1234567" + i, EXPIRY)));
    jobs.add(jobs.getFirst());
    Flux.fromIterable(jobs).flatMap(transport::send).then().block();
    assertEquals(jobs.size(), sent.size());
    var ids = new ArrayList<String>();
    for (MimeMessage mime : sent) {
      var parts = EmailTestSupport.parts(mime);
      String id = mime.getMessageID();
      ids.add(id);
      var expected = jobs.stream().filter(j -> id.equals("<" + j.delivery() + "@notifications.taska>"))
          .findFirst().orElseThrow().letter().code();
      for (var part : parts.values()) {
        assertTrue(part.contains(expected));
        assertEquals(1, java.util.regex.Pattern.compile("1234567[0-5]").matcher(part).results().count());
      }
    }
    assertEquals(2, java.util.Collections.frequency(ids, "<" + jobs.getFirst().delivery() + "@notifications.taska>"));
    var expired = NativeDeliveryTransport.Message.email(UUID.randomUUID(), null, "receiver@example.test",
        Instant.EPOCH, jobs.getFirst().letter());
    assertThrows(ru.taska.service.DeliveryFailure.class, () -> transport.send(expired).block());
    assertEquals(jobs.size(), sent.size());
  }
}
