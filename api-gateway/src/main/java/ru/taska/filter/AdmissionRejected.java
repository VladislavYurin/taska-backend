package ru.taska.filter;

/** Transport-only refusal before handler dispatch. */
public final class AdmissionRejected extends RuntimeException {
  private final int retryAfter;

  AdmissionRejected(int seconds) {
    super("Request rate limited", null, false, false);
    retryAfter = seconds;
  }

  public int retryAfter() {
    return retryAfter;
  }
}
