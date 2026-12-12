package ru.taska.service;

import static org.junit.jupiter.api.Assertions.*;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import ru.taska.api.b2b.v1.DownloadChunk;

class InvoiceStreamTest {
  @Test
  void onlyExactCompletePdfCanCommit() {
    var c =
        DownloadChunk.newBuilder()
            .setData(ByteString.copyFromUtf8("%PDF-1.6"))
            .setContentType("application/pdf")
            .setTotalBytes(16)
            .build();
    assertThrows(StatusRuntimeException.class, () -> new InvoiceStream().finish());
    assertThrows(StatusRuntimeException.class, () -> new InvoiceStream().append(c).finish());
    assertThrows(
        StatusRuntimeException.class, () -> new InvoiceStream().append(c).append(c).append(c));
    assertThrows(
        StatusRuntimeException.class,
        () -> new InvoiceStream().append(c.toBuilder().setTotalBytes(2097153).build()));
    assertThrows(
        StatusRuntimeException.class,
        () -> new InvoiceStream().append(c.toBuilder().setContentType("text/html").build()));
    assertEquals(16, new InvoiceStream().append(c).append(c).finish().length);
  }
}
