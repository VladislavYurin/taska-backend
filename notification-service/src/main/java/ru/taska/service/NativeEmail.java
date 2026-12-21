package ru.taska.service;

import java.net.URI;
import java.time.Instant;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;

/** Transient SMTP content. Never serialize this into the delivery queue or include it in diagnostics. */
public record NativeEmail(String title, String intro, String code, String url, String label,
                          Instant expires, String footer, String company) {
    private static final String LINK_WARNING =
            " Keep this link private. Do not forward this email or share the link with anyone.";

    private NativeEmail(String title, String intro, String code, String url, String label,
                        Instant expires, String footer) {
        this(title, intro, code, url, label, expires, footer, null);
    }

    /** Format only static product copy. Dynamic names, links and codes are never format strings. */
    NativeEmail branded(String product) {
        return new NativeEmail(title.formatted(product), intro.formatted(product, company),
                code, url, label, expires, footer.formatted(product), company);
    }

    public NativeEmail {
        if (title == null || title.isBlank() || title.contains("\r") || title.contains("\n")
                || (url == null) != (label == null)
                || (code != null && url != null)
                || (code != null || url != null) && expires == null) {
            throw new IllegalArgumentException("Invalid email content");
        }
        if (url != null) {
            URI uri;
            try {
                uri = URI.create(url);
            } catch (IllegalArgumentException ignored) {
                throw new IllegalArgumentException("Invalid email action");
            }
            if (!"https".equals(uri.getScheme()) || uri.getHost() == null
                    || uri.getRawUserInfo() != null || uri.getRawFragment() != null) {
                throw new IllegalArgumentException("Invalid email action");
            }
        }
    }

    public static NativeEmail confirmation(PrivateDeliveryPurpose purpose, String code, Instant expiry) {
        return confirmation(purpose, code, expiry, "");
    }

    public static NativeEmail confirmation(PrivateDeliveryPurpose purpose, String code, Instant expiry,
                                           String companyName) {
        if (code == null || code.isBlank()) throw new IllegalArgumentException("Missing confirmation");
        return switch (purpose) {
            case ADMIN_LOGIN -> code("Your %1$s Admin sign-in code",
                    "Enter this code in %1$s Admin to finish signing in.", code, expiry);
            case ADMIN_EMAIL_ENROLLMENT -> code("Verify your %1$s Admin email",
                    "Enter this code in %1$s Admin to verify this email address.", code, expiry);
            case CHANGE_EMAIL -> code("Verify your new %1$s email",
                    "Enter this code in %1$s to use this address for your account.", code, expiry);
            case OWNER_CONFIRMATION -> code("Confirm your action as company owner",
                    "Enter this code in %1$s to confirm the action you requested as owner.", code, expiry);
            case DELETE_ACCOUNT -> code("Confirm account deletion",
                    "Only enter this code if you want to delete your %1$s account.", code, expiry);
            case DELETE_TENANT -> code("Confirm company deletion",
                    "Check the company name in %1$s before you enter this code to delete it.", code, expiry)
                    .withCompany(companyName);
            case ACCOUNT_RECOVERY -> code("Reset your %1$s password",
                    "Use this code to continue resetting your password.", code, expiry);
            default -> throw new IllegalArgumentException("Unexpected confirmation purpose");
        };
    }

    public NativeEmail withCompany(String companyName) {
        String display = displayCompany(companyName);
        if (display.isEmpty()) return this;
        return new NativeEmail(title, intro + " Company: “%2$s”.", code, url, label, expires, footer,
                display);
    }

    private static String displayCompany(String name) {
        return name.replaceAll("[\\p{Cntrl}\\p{Zl}\\p{Zp}]", " ").strip();
    }

    private static NativeEmail code(String title, String intro, String code, Instant expiry) {
        return new NativeEmail(title,
                intro + " Never share this code with anyone, even if they claim to be from support.",
                code, null, null, expiry,
                "If you didn’t request this code, ignore this email and review your account security.");
    }

    public static NativeEmail recovery(String url, Instant expiry) {
        return new NativeEmail("Reset your %1$s password", "Choose a new password for your %1$s account." + LINK_WARNING,
                null, url, "Reset password", expiry,
                "If you didn’t request a reset, ignore this email. Your password won’t change.");
    }

    public static NativeEmail invitation(String name, String url, Instant expiry) {
        String company = displayCompany(name);
        String intro = company.isEmpty() ? "You have been invited to join a company on %1$s."
                : "You have been invited to join “%2$s” on %1$s.";
        return new NativeEmail("Your invitation to %1$s", intro + LINK_WARNING, null, url, "Accept invitation", expiry,
                "If you weren’t expecting this invitation, you can ignore this email.", company);
    }

    public static NativeEmail activity(String activity) {
        return new NativeEmail("New notification in %1$s",
                activity + " Open your notifications in %1$s for details.",
                null, null, null, null, "You can manage email notifications in your %1$s settings.");
    }

    public enum Notice {
        EMAIL_CHANGED("Your %1$s email changed",
                "The email address for your %1$s account has changed.",
                "If you didn’t make this change, contact support and review your account security."),
        PASSWORD_CHANGED("Your %1$s password changed",
                "Your %1$s password has been changed.",
                "If you didn’t make this change, reset your password and review your account security."),
        SECURITY("Check your %1$s account",
                "Open your security settings in %1$s to review recent account changes.",
                "Contact support if you don’t recognize this activity."),
        BILLING("Billing update in %1$s",
                "Open your company’s notifications in %1$s to review the billing update.",
                "You received this billing notice as the company owner."),
        ACTIVITY("New notification in %1$s",
                "Open your notifications in %1$s to see what’s new.",
                "You can manage email notifications in your %1$s settings.");

        private final NativeEmail content;

        Notice(String title, String intro, String footer) {
            content = new NativeEmail(title, intro, null, null, null, null, footer);
        }

        public NativeEmail content() {
            return content;
        }

        public NativeEmail content(String companyName) {
            return this == BILLING || this == ACTIVITY ? content.withCompany(companyName) : content;
        }
    }

    @Override
    public String toString() {
        return "NativeEmail[redacted]";
    }
}
