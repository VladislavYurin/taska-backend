package ru.taska.domain;

/** Technical fields only. Event payload and provider diagnostics never leave the owner database. */
public record ScopedRetryResult(OutboxStatus previous, int attempts, boolean updated) {
}
