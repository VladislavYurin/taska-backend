package ru.taska.notificationstorage;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailSendException;
import ru.taska.service.DeliveryFailure;

class NativeSmtpResponseTest {
  private RuntimeException classify(Exception cause) {
    return NativeNetworkDelivery.classify(
        new MailSendException("sensitive", null, Map.of(new Object(), cause)));
  }

  @Test
  void explicitRejectionsAreRetryableOrPermanentAndAmbiguousOutcomesRemainUnknown() {
    for (int code : new int[] {451, 550}) {
      var safe =
          assertInstanceOf(
              DeliveryFailure.class,
              classify(
                  new SMTPSendFailedException(
                      ".", code, "private reason", null, null, null, null)));
      assertEquals(code >= 500, safe.permanent());
      assertEquals("SMTP_REJECTED", safe.getMessage());
      assertNull(safe.getCause());
    }
    var timeout = classify(new java.net.SocketTimeoutException("private"));
    assertInstanceOf(IllegalStateException.class, timeout);
    assertEquals("Unconfirmed mail delivery", timeout.getMessage());
    assertNull(timeout.getCause());
  }
}
