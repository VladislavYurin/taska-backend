package ru.taska.retention;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Mono;

/**
 * One approved provider and one isolated workload identity. No bulk delete, user lookup or vault
 * read capability. IDs are opaque and credentials stay outside the inventory.
 */
public interface ExternalRetentionProvider {
  enum Dataset {
    database_backups("platform-operations", 35),
    object_backups("platform-operations", 35),
    backup_copies("platform-operations", 35),
    general_technical_logs("observability", 30),
    operational_security_logs("security-operations", 90);

    final String owner;
    final int days;

    Dataset(String owner, int days) {
      this.owner = owner;
      this.days = days;
    }

    boolean backup() {
      return days == 35;
    }

    String anchor() {
      return backup() ? "ORIGINAL_CAPTURED_AT" : "EVENT_AT";
    }

    String disposition() {
      return this == operational_security_logs ? "RESTRICT" : "ERASE";
    }
  }

  enum Review {
    BACKUP,
    NO_PERSONAL_EVIDENCE,
    BLOCKED_LEGAL
  }

  /** One immutable record UUID per physical generation. Each copy points back to its source. */
  record Version(
      UUID record,
      UUID subject,
      UUID provider,
      UUID objectId,
      long generation,
      Dataset dataset,
      Instant anchor,
      UUID copiedFrom,
      Review review,
      UUID legalDecision) {
    public Version {
      Objects.requireNonNull(record);
      Objects.requireNonNull(subject);
      Objects.requireNonNull(provider);
      Objects.requireNonNull(objectId);
      Objects.requireNonNull(dataset);
      Objects.requireNonNull(review);
      Objects.requireNonNull(anchor);
      if (generation <= 0
          || !anchor.truncatedTo(ChronoUnit.MICROS).equals(anchor)
          || dataset.backup() != (review == Review.BACKUP)
          || (dataset == Dataset.backup_copies) != (copiedFrom != null)
          || record.equals(copiedFrom)
          || (review == Review.BLOCKED_LEGAL) != (legalDecision != null))
        throw new IllegalArgumentException("Unverified external retention metadata");
    }

    public Instant deadline() {
      return anchor.plus(Duration.ofDays(dataset.days));
    }
  }

  /** The provider validates a signed privacy receipt and commits only this approved subset. */
  record LegalBlock(
      UUID decisionReceiptId,
      UUID record,
      long generation,
      Set<String> fields,
      String applicableLiability,
      Set<String> legalBasis,
      Instant startEventAt,
      Instant eraseAfter) {
    public LegalBlock {
      fields = Set.copyOf(fields);
      legalBasis = Set.copyOf(legalBasis);
      if (decisionReceiptId == null
          || record == null
          || generation < 1
          || fields.isEmpty()
          || !Set.of("eventAt", "actorRef", "eventType", "purpose", "accessResult", "caseRef")
              .containsAll(fields)
          || applicableLiability == null
          || !applicableLiability.matches("[A-Z][A-Z0-9_]{1,63}")
          || legalBasis.isEmpty()
          || !Set.of("GDPR_6_1_C", "LOPDGDD_ART_32").containsAll(legalBasis)
          || startEventAt == null
          || !startEventAt.atOffset(ZoneOffset.UTC).plusYears(3).toInstant().equals(eraseAfter))
        throw new IllegalArgumentException("Invalid BLOCKED_LEGAL manifest");
    }
  }

  record Effect(Version version, UUID decisionId, LegalBlock block) {
    public Effect {
      Objects.requireNonNull(version);
      Objects.requireNonNull(decisionId);
      if ((block != null) != (version.review() == Review.BLOCKED_LEGAL)
          || (block != null
              && (!version.legalDecision().equals(block.decisionReceiptId())
                  || !version.record().equals(block.record())
                  || version.generation() != block.generation()
                  || block.startEventAt().isBefore(version.anchor()))))
        throw new IllegalArgumentException("Disposition mismatch");
    }
  }

  record Receipt(Version version, UUID decisionId) {}

  UUID id();

  String owner();

  /**
   * Exact current generation and reviewed metadata. Missing or unknown versions must fail closed.
   */
  Mono<Version> inspect(Version expected);

  Mono<LegalBlock> approvedBlock(Version version);

  /**
   * Conditionally seal only the approved fields in the isolated legal vault, keyed by decisionId.
   * Return the committed metadata only. There is deliberately no read method.
   */
  Mono<Effect> sealOnce(Effect effect);

  /** Empty only if the authoritative ledger confirms no effect. An outage must signal an error. */
  Mono<Receipt> receipt(UUID decisionId);

  /**
   * Atomically compare the complete version, verify any legal receipt and store a tombstone and
   * durable receipt with the effect. The same decision MUST return the same receipt. Restrict
   * personal evidence before removing the ordinary copy. Never reconstruct old data.
   */
  Mono<Receipt> applyOnce(Effect effect);
}
