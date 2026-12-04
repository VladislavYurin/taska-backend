package ru.taska.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.taska.storage.dto.PresignedUploadResult;

class AttachmentMapperExpiryTest {
    @ParameterizedTest
    @ValueSource(longs = {0L, 137L, 300L, 900L})
    @DisplayName("Срок producer передаётся без подмены; ключ и ссылка сохраняются")
    void preservesProducerExpiry(long seconds) {
        var source = new PresignedUploadResult("owned-key", "https://example.invalid/upload", seconds);
        var response = new AttachmentMapper().toUploadUrlResponse(source);
        assertEquals(seconds, response.getExpiresIn());
        assertEquals(source.objectKey(), response.getObjectKey());
        assertEquals(source.url(), response.getUploadUrl());
    }
}
