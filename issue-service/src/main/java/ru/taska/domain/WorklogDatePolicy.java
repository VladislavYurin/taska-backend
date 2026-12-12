package ru.taska.domain;

import java.time.Clock;
import java.time.LocalDate;
import java.util.Objects;

/** Общая граница допустимой даты списания для classic и tenant-storage. */
public record WorklogDatePolicy(int maxFutureDays, Clock clock) {
    public WorklogDatePolicy {
        Objects.requireNonNull(clock);
    }

    public LocalDate latestWorkDate() {
        return LocalDate.now(clock).plusDays(maxFutureDays);
    }
}
