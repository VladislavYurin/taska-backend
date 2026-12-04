package ru.taska.capability;

import com.google.protobuf.CodedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import ru.taska.api.registry.v1.IssueTypeDeletionIntent;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;

/** Идентичность команды из журнала владельца; состояние не меняет отпечаток команды. */
public final class TypeDeletionIntentProof {
  private TypeDeletionIntentProof() {}

  public static UUID id(String value) {
    try {
      UUID id = UUID.fromString(value);
      if (!id.toString().equals(value) || id.equals(new UUID(0, 0))) throw corrupt();
      return id;
    } catch (IllegalArgumentException error) {
      throw corrupt();
    }
  }

  public static void validate(IssueTypeDeletionIntent intent) {
    id(intent.getProjectId());
    id(intent.getOperationId());
    id(intent.getSourceGeneration());
    id(intent.getActorUserId());
    TypeOperationAuthority.validate(intent.getSavedAuthority());
    if (!intent.getActorUserId().equals(intent.getSavedAuthority().getActorUserId())
        || !intent.getProjectId().equals(intent.getSavedAuthority().getProjectId())
        || !intent.getOperationId().equals(intent.getSavedAuthority().getOperationId())
        || !intent.getSourceCode().matches("[A-Z][A-Z0-9_]{1,31}")
        || intent.hasTargetCode() != intent.hasTargetGeneration()
        || !Set.of("PENDING", "CANCELLING", "COMPLETED", "CANCELLED").contains(intent.getState())
        || intent.getOriginalHeader().getRequestId().isBlank()
        || intent.getOriginalHeader().getRequestId().length() > 256) throw corrupt();
    if (intent.hasTargetCode()) {
      id(intent.getTargetGeneration());
      if (!intent.getTargetCode().matches("[A-Z][A-Z0-9_]{1,31}")
          || intent.getTargetCode().equals(intent.getSourceCode())) throw corrupt();
    } else if (!intent.getStatusMappingsMap().isEmpty()) throw corrupt();
    if (intent.getStatusMappingsMap().entrySet().stream()
        .anyMatch(
            e ->
                !e.getKey().matches("[A-Z][A-Z0-9_]{1,63}")
                    || !e.getValue().matches("[A-Z][A-Z0-9_]{1,63}"))) throw corrupt();
  }

  public static String fingerprint(IssueTypeDeletionIntent intent) {
    validate(intent);
    try {
      var bytes = new ByteArrayOutputStream();
      var output = CodedOutputStream.newInstance(bytes);
      output.useDeterministicSerialization();
      intent.toBuilder().clearState().build().writeTo(output);
      output.flush();
      return HexFormat.of()
          .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
    } catch (IOException | NoSuchAlgorithmException error) {
      throw new IllegalStateException(error);
    }
  }

  public static DomainException corrupt() {
    return new DomainException(DomainStatus.DATA_LOSS, "TYPE_DELETION_PROOF_INVALID");
  }
}
