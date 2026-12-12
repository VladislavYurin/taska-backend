package ru.taska.controller;

import java.util.List;
import java.util.UUID;
import tools.jackson.databind.util.StdConverter;

/** Generated optional lists default to empty. Reject an explicitly submitted empty list. */
public final class AdminTenantIds extends StdConverter<List<UUID>, List<UUID>> {
  @Override
  public List<UUID> convert(List<UUID> ids) {
    if (ids == null || ids.isEmpty())
      throw new IllegalArgumentException("Expected a non-empty selection");
    return ids;
  }
}
