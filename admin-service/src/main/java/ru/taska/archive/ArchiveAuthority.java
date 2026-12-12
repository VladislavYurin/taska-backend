package ru.taska.archive;

import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jwt.SignedJWT;
import java.security.*;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.*;

/** Short-lived operator IAM decision. No user-supplied identity or profile lookup. */
record ArchiveAuthority(
    String command,
    UUID requestId,
    UUID caseId,
    UUID operatorId,
    UUID tenantId,
    String role,
    long authVersion,
    boolean mfa,
    boolean allowed,
    Instant issuedAt,
    Instant expiresAt,
    List<UUID> documents,
    UUID permitId,
    UUID recipient,
    UUID channel,
    String authority,
    String method,
    List<UUID> evidence,
    boolean archiveOnly,
    boolean noPriorDelivery,
    RSAPublicKey recipientKey) {
  static ArchiveAuthority verify(String jwt, RSAPublicKey issuer) throws Exception {
    var signed = SignedJWT.parse(jwt);
    var h = signed.getHeader();
    require(
        JWSAlgorithm.RS256.equals(h.getAlgorithm())
            && new JOSEObjectType("taska-archive+jwt").equals(h.getType())
            && signed.verify(new RSASSAVerifier(issuer)));
    var c = signed.getJWTClaimsSet();
    require(
        "taska-operator-iam".equals(c.getIssuer())
            && List.of("archive-case").equals(c.getAudience()));
    require(c.getNotBeforeTime() == null || !c.getNotBeforeTime().after(c.getIssueTime()));
    var key = c.getStringClaim("recipientKey");
    return new ArchiveAuthority(
        c.getStringClaim("command"),
        UUID.fromString(c.getJWTID()),
        UUID.fromString(c.getStringClaim("caseId")),
        UUID.fromString(c.getSubject()),
        UUID.fromString(c.getStringClaim("tenantId")),
        c.getStringClaim("role"),
        c.getLongClaim("authVersion"),
        Boolean.TRUE.equals(c.getBooleanClaim("webEmailMfa")),
        Boolean.TRUE.equals(c.getBooleanClaim("financialCaseAllowed")),
        c.getIssueTime().toInstant(),
        c.getExpirationTime().toInstant(),
        ids(c.getStringListClaim("documentIds")),
        id(c.getStringClaim("permitId")),
        id(c.getStringClaim("verifiedRecipientRef")),
        id(c.getStringClaim("deliveryChannelRef")),
        c.getStringClaim("authority"),
        c.getStringClaim("verificationMethod"),
        ids(c.getStringListClaim("privateEvidenceRefs")),
        "FINANCIAL_ARCHIVE".equals(c.getStringClaim("source")),
        Boolean.TRUE.equals(c.getBooleanClaim("noPriorDeliveryVerified")),
        key == null ? null : publicKey(Base64.getDecoder().decode(key)));
  }

  private static UUID id(String s) {
    return s == null ? null : UUID.fromString(s);
  }

  private static List<UUID> ids(List<String> strings) {
    return strings == null ? List.of() : strings.stream().map(UUID::fromString).sorted().toList();
  }

  static RSAPublicKey publicKey(byte[] der) throws Exception {
    var key =
        (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
    require(key.getModulus().bitLength() >= 2048);
    return key;
  }

  boolean current(String action, Instant now) {
    return action.equals(command)
        && allowed
        && archiveOnly
        && authVersion > 0
        && !issuedAt.isAfter(now)
        && expiresAt.isAfter(now)
        && !expiresAt.isAfter(issuedAt.plusSeconds(60))
        && ("SERVICE".equals(role) || ("GLOBAL_ADMIN".equals(role) && mfa))
        && documents.size() >= 1
        && documents.size() <= 8
        && new HashSet<>(documents).size() == documents.size();
  }

  boolean verified() {
    return recipient != null
        && channel != null
        && recipientKey != null
        && evidence.size() >= 2
        && evidence.size() <= 4
        && new HashSet<>(evidence).size() == evidence.size()
        && (("DOCUMENT_ADDRESSEE".equals(authority) && "CHANNEL_AND_REFERENCE".equals(method))
            || (("DOCUMENT_ADDRESSEE".equals(authority)
                    || "CURRENT_REPRESENTATIVE".equals(authority))
                && "MANUAL_AUTHORITY".equals(method)));
  }

  static void require(boolean valid) {
    if (!valid) throw new SecurityException("Archive access denied");
  }
}
