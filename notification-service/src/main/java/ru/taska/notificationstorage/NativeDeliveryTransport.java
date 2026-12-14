package ru.taska.notificationstorage;

import jakarta.mail.internet.MimeMessage;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.UUID;
import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.*;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.service.DeliveryFailure;
import ru.taska.service.TelegramSender;
import ru.taska.service.EmailMessageFactory;

/**
 * No queue persistence, recipient or SMTP exception logging. Injectable fake in integration tests.
 */
public interface NativeDeliveryTransport {
  record RegistrationMail(EmailMessageFactory.Registration kind, String link, Instant expires) {
    @Override
    public String toString() {
      return "RegistrationMail[redacted]";
    }
  }

  record Message(
      UUID delivery,
      UUID tenant,
      String channel,
      String email,
      Long chat,
      String title,
      String body,
      Instant until,
      RegistrationMail registration) {
    public Message(UUID delivery, UUID tenant, String channel, String email, Long chat, String title,
                   String body, Instant until) {
      this(delivery, tenant, channel, email, chat, title, body, until, null);
    }

    public static Message registration(UUID delivery, String email, Instant until, RegistrationMail mail) {
      return new Message(delivery, null, "EMAIL", email, null, "", "", until, mail);
    }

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
  private final EmailMessageFactory messages;

  NativeNetworkDelivery(
      JavaMailSender mail,
      TelegramSender telegram,
      EmailMessageFactory messages,
      @Value("${notification.email.from:${spring.mail.username:}}") String from) {
    this.mail = mail;
    this.telegram = telegram;
    this.from = from;
    this.messages = messages;
  }

  // Only an explicit SMTP negative response to this one-message send permits automatic retry.
  static RuntimeException classify(MailSendException error) {
    var failures = error.getMessageExceptions();
    if (failures.length == 1) {
      Throwable cause = failures[0];
      for (int depth = 0; cause != null && depth < 6; depth++, cause = cause.getCause()) {
        int code =
            switch (cause) {
              case SMTPSendFailedException smtp -> smtp.getReturnCode();
              case SMTPAddressFailedException smtp -> smtp.getReturnCode();
              default -> 0;
            };
        if (code >= 400 && code < 600)
          return new DeliveryFailure("SMTP_REJECTED", code >= 500, false, 0);
      }
    }
    return new IllegalStateException("Unconfirmed mail delivery");
  }

  @Override
  public Mono<Void> send(Message m) {
    return Mono.defer(
        () -> {
          if (!Instant.now().isBefore(m.until()))
            return Mono.error(new DeliveryFailure("PRE_SEND_EXPIRED", false, false, 0));
          if (m.channel().equals("TELEGRAM"))
            return telegram
                .reply(m.chat(), m.title() + "\n\n" + m.body())
                .timeout(Duration.ofSeconds(15));
          return Mono.fromRunnable(
                  () -> {
                    // BoundedElastic scheduling may wait: check the short authority lease inside
                    // the actual send task.
                    if (!Instant.now().isBefore(m.until()))
                      throw new DeliveryFailure("PRE_SEND_EXPIRED", false, false, 0);
                    try {
                      MimeMessage msg =
                          new MimeMessage(mail.createMimeMessage().getSession()) {
                            @Override
                            protected void updateMessageID()
                                throws jakarta.mail.MessagingException {
                              setHeader("Message-ID", "<" + m.delivery() + "@notifications.taska>");
                            }
                          };
                      var registration = m.registration();
                      if (registration != null) {
                        messages.registration(msg, registration.kind(), m.email(),
                            registration.link(), registration.expires());
                      } else {
                        MimeMessageHelper h =
                            new MimeMessageHelper(msg, false, StandardCharsets.UTF_8.name());
                        h.setFrom(from);
                        h.setTo(m.email());
                        h.setSubject(m.title());
                        h.setText(m.body(), false);
                      }
                      if (!Instant.now().isBefore(m.until()))
                        throw new DeliveryFailure("PRE_SEND_EXPIRED", false, false, 0);
                      mail.send(msg);
                    } catch (MailSendException e) {
                      throw classify(e);
                    } catch (jakarta.mail.MessagingException | MailAuthenticationException e) {
                      throw new DeliveryFailure("MAIL_PREPARATION", false, false, 0);
                    }
                  })
              .subscribeOn(Schedulers.boundedElastic())
              .timeout(Duration.ofSeconds(15))
              .then();
        });
  }
}
