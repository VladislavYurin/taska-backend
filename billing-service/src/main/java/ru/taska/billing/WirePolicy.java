package ru.taska.billing;

import java.time.*;
import reactor.core.publisher.Mono;
import ru.taska.capability.CapabilityFacts.Flag;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.configuration.PlatformConfigurationSnapshotCache;
import ru.taska.exception.DomainStatus;

/** WIRE_PAYMENT controls issue only. The actual statement arrival must remain recordable. */
@FunctionalInterface
interface WirePolicy {
  record Snapshot(boolean enabled, int reconciliationSeconds, Instant validUntil) {
    public Snapshot {
      if (reconciliationSeconds < 1 || reconciliationSeconds > 31536000 || validUntil == null)
        throw CatalogErrors.invalid();
    }

    boolean live(Instant now) {
      return enabled && now.isBefore(validUntil);
    }
  }

  Mono<Snapshot> current();

  static WirePolicy managed(ManagedDomainReads reads) {
    if (reads == null)
      return () ->
          Mono.error(CatalogErrors.fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE"));
    var flags =
        new PlatformConfigurationSnapshotCache(
            reads::configuration,
            (c, e) -> Mono.just(false),
            Clock.systemUTC(),
            Duration.ofSeconds(30));
    return () ->
        flags
            .resolve(PlatformConfigurationSnapshotCache.Use.ADMISSION)
            .map(
                lease ->
                    new Snapshot(
                        Boolean.TRUE.equals(lease.flags().get(Flag.WIRE_PAYMENT)),
                        Math.toIntExact(
                            lease.duration("WIRE_RECONCILIATION_TARGET_SECONDS").toSeconds()),
                        lease.validUntil()));
  }
}
