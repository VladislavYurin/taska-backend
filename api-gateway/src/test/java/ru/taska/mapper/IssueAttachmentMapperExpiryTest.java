package ru.taska.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.taska.api.issue.attachment.v1.CreateAttachmentUploadUrlResponse;

class IssueAttachmentMapperExpiryTest {
    @ParameterizedTest
    @ValueSource(longs = {0L, 137L, 300L, 900L})
    @DisplayName("Срок producer передаётся без подмены; ключ и ссылка сохраняются")
    void preservesProducerExpiry(long seconds) {
        var source = CreateAttachmentUploadUrlResponse.newBuilder()
                .setObjectKey("owned-key").setUploadUrl("https://example.invalid/upload")
                .setExpiresIn(seconds).build();
        var response = new IssueAttachmentMapper(null).toCreateAttachmentUploadUrlResponseDto(source);
        assertEquals(Long.valueOf(seconds), response.getExpiresInSeconds());
        assertEquals(source.getObjectKey(), response.getObjectKey());
        assertEquals(source.getUploadUrl(), response.getUploadUrl().toString());
    }
}
