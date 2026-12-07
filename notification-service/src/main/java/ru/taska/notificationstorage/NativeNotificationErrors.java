package ru.taska.notificationstorage;

import ru.taska.exception.*;

/** Never leak database diagnostics, contacts, message text, challenge hashes or links. */
public final class NativeNotificationErrors {
  private NativeNotificationErrors() {}

  public static Throwable safe(Throwable error) {
    if (error instanceof DomainException || error instanceof io.grpc.StatusRuntimeException)
      return error;
    if (error instanceof org.springframework.dao.DataAccessException
        || error instanceof org.springframework.transaction.TransactionException
        || error instanceof io.r2dbc.spi.R2dbcException)
      return NativeNotificationPolicy.unavailable();
    return new DomainException(DomainStatus.INTERNAL, "NOTIFICATION_OPERATION_FAILED");
  }
}
