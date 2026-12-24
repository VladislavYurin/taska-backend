package ru.taska.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.mail.internet.MimeMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.config.EmailTemplateConfiguration;
import ru.taska.domain.Notification;
import ru.taska.domain.NotificationType;
import ru.taska.testutil.EmailTestSupport;

class EmailProductNameTest {
    private static final String TO = "viewer@example.test";
    private static final Instant EXPIRY = Instant.parse("2035-09-10T09:30:00Z");
    private static final String LINK = "https://app.example.test/join?token=sample";
    private final JavaMailSenderImpl mail = new JavaMailSenderImpl();

    private EmailMessageFactory factory(String name) {
        return new EmailMessageFactory(mail, new EmailTemplateConfiguration().emailTemplateEngine(),
                "https://app.example.test", "#1264ac", "Workspace", "sender@example.test", name);
    }

    @Test
    void allTemplatesUseIndependentEscapedName() throws Exception {
        var brand = "A&B <Lab> 10%";
        var factory = factory(brand);
        var all = new ArrayList<>(List.of(factory.signup(TO, LINK, EXPIRY),
                factory.invitation(TO, LINK, EXPIRY), factory.existingAccount(TO),
                factory.notification(Notification.builder().title("Welcome to Taska")
                        .notificationType(NotificationType.USER_INVITED).body("Welcome").build(), TO)));
        var admin = factory.nativeMessage(mail.createMimeMessage(), TO,
                NativeEmail.confirmation(PrivateDeliveryPurpose.ADMIN_LOGIN, "01234567", EXPIRY));
        all.add(admin);
        all.add(factory.nativeMessage(mail.createMimeMessage(), TO, NativeEmail.invitation("North", LINK, EXPIRY)));
        all.add(factory.nativeMessage(mail.createMimeMessage(), TO, NativeEmail.recovery(LINK, EXPIRY)));
        for (var notice : NativeEmail.Notice.values())
            all.add(factory.nativeMessage(mail.createMimeMessage(), TO, notice.content()));
        for (var message : all) {
            var parts = EmailTestSupport.parts(message);
            assertFalse(message.getSubject().contains("Taska"));
            assertTrue(parts.get("text").contains(brand + " · Workspace"));
            assertTrue(parts.get("html").contains("A&amp;B &lt;Lab&gt; 10%"));
            assertFalse(parts.get("html").contains("<Lab>"));
            for (String part : parts.values()) assertFalse(part.contains("Taska") || part.contains("%1$s"));
        }
        assertEquals("Your " + brand + " Admin sign-in code", admin.getSubject());
    }

    @Test
    void doesNotRewriteNamesOrLinks() throws Exception {
        var factory = factory("Acme");
        var title = "Taska migration";
        var issue = factory.notification(Notification.builder().title(title).body(title).build(), TO);
        assertEquals(title, issue.getSubject());
        var url = LINK + "Taska";
        var invite = factory.nativeMessage(mail.createMimeMessage(), TO,
                NativeEmail.invitation("Taska 100% %1$s", url, EXPIRY));
        for (String part : EmailTestSupport.parts(invite).values()) {
            assertTrue(part.contains("Taska 100% %1$s"));
            assertTrue(part.contains(url));
        }
    }

    @Test
    void defaultAndHeaderSafety() throws Exception {
        assertEquals("You're invited to Ladzu", factory("  ").invitation(TO, LINK, EXPIRY).getSubject());
        assertThrows(IllegalArgumentException.class, () -> factory("Product\r\nBcc: other@example.test"));
    }
}
