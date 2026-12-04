package ru.taska.avatar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

class AvatarLimitsTest {
    @Test
    void decimalBoundaryIsIndependentOfTheSharedStorageLimit() {
        var limits = new AvatarLimits(2_000_000);
        assertThatCode(() -> limits.validate("image/png", 2_000_000)).doesNotThrowAnyException();
        for (long size : new long[]{0, -1, 2_000_001, 2_097_152}) {
            var error = assertThrows(DomainException.class, () -> limits.validate("image/png", size));
            assertThat(error.getStatus()).isEqualTo(DomainStatus.INVALID_ARGUMENT);
            assertThat(error.getDetails()).containsEntry("reason", "AVATAR_SIZE_INVALID")
                    .containsEntry("maxSizeBytes", "2000000");
        }
        assertThatThrownBy(() -> new AvatarLimits(2_000_001)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void reducedLimitAndMimePolicyDoNotExpandToAttachmentTypes() {
        var limits = new AvatarLimits(100);
        for (String mime : AvatarLimits.CONTENT_TYPES) {
            assertThatCode(() -> limits.validate(mime, 100)).doesNotThrowAnyException();
        }
        assertThat(assertThrows(DomainException.class, () -> limits.validate("image/png", 101)).getDetails())
                .containsEntry("maxSizeBytes", "100");
        for (String mime : new String[]{null, "image/svg+xml", "text/html", "IMAGE/PNG"}) {
            assertThat(assertThrows(DomainException.class, () -> limits.validate(mime, 1)).getDetails())
                    .containsEntry("reason", "AVATAR_CONTENT_TYPE_INVALID");
        }
    }
}
