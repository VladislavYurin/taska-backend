package ru.taska.notificationstorage;

import jakarta.mail.internet.MimeMessage;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.mail.javamail.*;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.service.TelegramSender;

/**
 * No queue persistence, recipient or SMTP exception logging. Injectable fake in integration tests.
 */
public interface NativeDeliveryTransport {
  record Message(
      UUID delivery,
      UUID tenant,
      String channel,
      String email,
      Long chat,
      String title,
      String body,
      Instant until) {
    @Override
    public String toString() {
      return "DeliveryMessage[redacted]";
    }
  }

  Mono<Void> send(Message message);
}

@Component
@Profile("tenant-storage")
class NativeNetworkDelivery implements NativeDeliveryTransport {
  private final JavaMailSender mail;
  private final TelegramSender telegram;
  private final String from;

  NativeNetworkDelivery(
      JavaMailSender mail,
      TelegramSender telegram,
      @Value("${notification.email.from:${spring.mail.username:}}") String from) {
    this.mail = mail;
    this.telegram = telegram;
    this.from = from;
  }

  @Override
  public Mono<Void> send(Message m) {
    return Mono.defer(
        () -> {
          if (!Instant.now().isBefore(m.until()))
            return Mono.error(new IllegalStateException("Delivery authorization expired"));
          if (m.channel().equals("TELEGRAM"))
            return telegram
                .reply(m.chat(), m.title() + "\n\n" + m.body())
                .timeout(Duration.ofSeconds(15));
          return Mono.fromRunnable(
                  () -> {
                    // BoundedElastic scheduling may wait: check the short authority lease inside
                    // the actual send task.
                    if (!Instant.now().isBefore(m.until()))
                      throw new IllegalStateException("Delivery authorization expired");
                    try {
                      MimeMessage msg =
                          new MimeMessage((jakarta.mail.Session) null) {
                            @Override
                            protected void updateMessageID()
                                throws jakarta.mail.MessagingException {
                              setHeader("Message-ID", "<" + m.delivery() + "@notifications.taska>");
                            }
                          };
                      MimeMessageHelper h =
                          new MimeMessageHelper(msg, false, StandardCharsets.UTF_8.name());
                      h.setFrom(from);
                      h.setTo(m.email());
                      h.setSubject(m.title());
                      h.setText(m.body(), false);
                      mail.send(msg);
                    } catch (jakarta.mail.MessagingException e) {
                      throw new IllegalStateException("Mail preparation unavailable");
                    }
                  })
              .subscribeOn(Schedulers.boundedElastic())
              .timeout(Duration.ofSeconds(15))
              .then();
        });
  }
}
