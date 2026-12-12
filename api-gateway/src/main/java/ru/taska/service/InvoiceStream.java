package ru.taska.service;

import io.grpc.Status;
import java.io.ByteArrayOutputStream;
import ru.taska.api.b2b.v1.DownloadChunk;

/** Validate a bounded, complete PDF before committing a successful HTTP response. */
final class InvoiceStream {
  private final ByteArrayOutputStream output = new ByteArrayOutputStream();
  private long expected;

  InvoiceStream append(DownloadChunk chunk) {
    if (output.size() == 0) expected = chunk.getTotalBytes();
    if (!"application/pdf".equals(chunk.getContentType())
        || expected < 16
        || expected > 2 * 1024 * 1024
        || (chunk.hasTotalBytes() && expected != chunk.getTotalBytes())
        || chunk.getData().isEmpty()
        || output.size() + chunk.getData().size() > expected)
      throw Status.UNAVAILABLE.asRuntimeException();
    output.writeBytes(chunk.getData().toByteArray());
    return this;
  }

  byte[] finish() {
    var pdf = output.toByteArray();
    if (pdf.length != expected
        || pdf.length < 16
        || !new String(pdf, 0, 5, java.nio.charset.StandardCharsets.US_ASCII).equals("%PDF-"))
      throw Status.UNAVAILABLE.asRuntimeException();
    return pdf;
  }
}
