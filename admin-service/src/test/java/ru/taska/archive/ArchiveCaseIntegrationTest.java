package ru.taska.archive;

import static org.junit.jupiter.api.Assertions.*;

import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.*;
import com.nimbusds.jwt.*;
import java.security.*;
import java.security.interfaces.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;

@Testcontainers
@Timeout(90)
class ArchiveCaseIntegrationTest {
  @Container static final PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
  static KeyPair issuer, recipient;

  static Connection db() throws SQLException {
    return DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
  }

  @BeforeAll
  static void start() throws Exception {
    var generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    issuer = generator.generateKeyPair();
    recipient = generator.generateKeyPair();
    try (var db = db();
        var liquibase =
            new liquibase.Liquibase(
                "db/changelog/db.changelog-master.yaml",
                new liquibase.resource.ClassLoaderResourceAccessor(),
                new liquibase.database.jvm.JdbcConnection(db))) {
      liquibase.update("");
    }
  }

  final UUID caseId = UUID.randomUUID(),
      actor = UUID.randomUUID(),
      tenant = UUID.randomUUID(),
      document = UUID.randomUUID(),
      beneficiary = UUID.randomUUID(),
      channel = UUID.randomUUID(),
      email = UUID.randomUUID(),
      proof = UUID.randomUUID();
  final AtomicInteger streams = new AtomicInteger();
  final AtomicBoolean fail = new AtomicBoolean();
  final ArchiveCase.Archive documents =
      new ArchiveCase.Archive() {
        public boolean ready(UUID t, UUID doc) {
          return tenant.equals(t) && document.equals(doc);
        }

        public byte[] read(UUID t, UUID doc) throws Exception {
          assertEquals(1, count("DELIVERY_PERMIT_CONSUMED"));
          assertTrue(ready(t, doc));
          return new byte[] {1, 2, 3, 4};
        }
      };
  final ArchiveCase cases =
      new ArchiveCase(
          ArchiveCaseIntegrationTest::db,
          documents,
          (a, files) -> {
            assertEquals(1, count("STREAM_STARTED"));
            streams.incrementAndGet();
            String ciphertext = ArchiveCaseCli.sealed(a, files);
            var jwe = JWEObject.parse(ciphertext);
            jwe.decrypt(new RSADecrypter((RSAPrivateKey) recipient.getPrivate()));
            var body = ArchiveAudit.JSON.readTree(jwe.getPayload().toBytes());
            assertEquals(beneficiary.toString(), body.path("recipient").asString());
            assertArrayEquals(
                new byte[] {1, 2, 3, 4},
                body.path("documents").path(document.toString()).binaryValue());
            if (fail.get()) throw new java.io.IOException();
          });

  private SignedJWT jwt(String step, UUID permit, Map<String, Object> changed) throws Exception {
    var now = Instant.now();
    var c =
        new JWTClaimsSet.Builder()
            .issuer("taska-operator-iam")
            .audience("archive-case")
            .subject(actor.toString())
            .issueTime(java.util.Date.from(now.minusSeconds(1)))
            .expirationTime(java.util.Date.from(now.plusSeconds(50)))
            .jwtID(UUID.randomUUID().toString())
            .claim("caseId", caseId.toString())
            .claim("tenantId", tenant.toString())
            .claim("documentIds", List.of(document.toString()))
            .claim("command", step)
            .claim("role", "SERVICE")
            .claim("authVersion", 1)
            .claim("source", "FINANCIAL_ARCHIVE")
            .claim("verifiedRecipientRef", beneficiary.toString())
            .claim("deliveryChannelRef", channel.toString())
            .claim("authority", "DOCUMENT_ADDRESSEE")
            .claim("verificationMethod", "CHANNEL_AND_REFERENCE")
            .claim("privateEvidenceRefs", List.of(email.toString(), proof.toString()))
            .claim("financialCaseAllowed", true)
            .claim(
                "recipientKey",
                Base64.getEncoder().encodeToString(recipient.getPublic().getEncoded()));
    if (permit != null) c.claim("permitId", permit.toString());
    changed.forEach(c::claim);
    var jwt =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256)
                .type(new JOSEObjectType("taska-archive+jwt"))
                .build(),
            c.build());
    jwt.sign(new RSASSASigner(issuer.getPrivate()));
    return jwt;
  }

  ArchiveAuthority signed(String step, UUID permit, Map<String, Object> changes) throws Exception {
    return ArchiveAuthority.verify(
        jwt(step, permit, changes).serialize(), (RSAPublicKey) issuer.getPublic());
  }

  ArchiveCase.Permit run(String action, ArchiveCase.Permit permit, Map<String, Object> changes)
      throws Exception {
    return cases.execute(
        action,
        signed(action, permit == null ? null : permit.id(), changes),
        permit == null ? null : permit.secret());
  }

  int count(String action) throws Exception {
    try (var db = db();
        var p =
            db.prepareStatement(
                "SELECT count(*) FROM taska.admin_audit_log WHERE case_id=? AND action=?")) {
      p.setObject(1, caseId);
      p.setString(2, action);
      try (var r = p.executeQuery()) {
        r.next();
        return r.getInt(1);
      }
    }
  }

  @Test
  void commitBeforeStreamAndOneRacingDelivery() throws Exception {
    run("plan", null, Map.of());
    var permit = run("verify", null, Map.of());
    var barrier = new CyclicBarrier(2);
    Callable<Boolean> race =
        () -> {
          barrier.await(10, TimeUnit.SECONDS);
          try {
            run("deliver", permit, Map.of());
            return true;
          } catch (SecurityException denied) {
            return false;
          }
        };
    try (var pool = Executors.newFixedThreadPool(2)) {
      var left = pool.submit(race);
      var right = pool.submit(race);
      assertNotEquals(left.get(), right.get());
    }
    for (String event :
        List.of(
            "CASE_OPENED",
            "IDENTITY_VERIFIED",
            "DELIVERY_PERMITTED",
            "DELIVERY_PERMIT_CONSUMED",
            "STREAM_STARTED",
            "DELIVERY_CONFIRMED",
            "CASE_CLOSED",
            "ACCESS_DECLINED")) assertEquals(1, count(event), event);
    assertEquals(1, streams.get());
    assertThrows(
        SecurityException.class,
        () -> run("verify", null, Map.of("noPriorDeliveryVerified", true)));
    try (var db = db();
        var p =
            db.prepareStatement(
                "SELECT details_json::text FROM taska.admin_audit_log WHERE case_id=?")) {
      p.setObject(1, caseId);
      try (var r = p.executeQuery()) {
        while (r.next()) assertFalse(r.getString(1).contains(permit.secret()));
      }
    }
  }

  @Test
  void rejectsRecycledEmailFormerOwnerLegalBlockWrongScopeAndStaleAuthority() throws Exception {
    assertThrows(
        SecurityException.class,
        () ->
            ArchiveAuthority.verify(
                jwt("plan", null, Map.of()).serialize(), (RSAPublicKey) recipient.getPublic()));
    run("plan", null, Map.of());
    List<Map<String, Object>> bad =
        List.of(
            Map.of("authority", "FORMER_OWNER"),
            Map.of("source", "BLOCKED_LEGAL"),
            Map.of("privateEvidenceRefs", List.of(email.toString())),
            Map.of("verificationMethod", "EMAIL_ONLY"),
            Map.of("documentIds", List.of(UUID.randomUUID().toString())),
            Map.of("role", "GLOBAL_ADMIN"),
            Map.of("financialCaseAllowed", false),
            Map.of("tenantId", UUID.randomUUID().toString()));
    for (var change : bad) assertThrows(SecurityException.class, () -> run("verify", null, change));
    assertEquals(bad.size(), count("ACCESS_DECLINED"));
    var ticket = run("verify", null, Map.of());
    assertThrows(
        SecurityException.class,
        () -> run("deliver", ticket, Map.of("verifiedRecipientRef", UUID.randomUUID().toString())));
    assertThrows(SecurityException.class, () -> run("deliver", ticket, Map.of("authVersion", 2)));
    assertThrows(
        SecurityException.class,
        () -> run("deliver", ticket, Map.of("financialCaseAllowed", false)));
    assertThrows(
        SecurityException.class,
        () -> run("deliver", new ArchiveCase.Permit(ticket.id(), "a".repeat(43)), Map.of()));
    assertEquals(0, count("DELIVERY_PERMIT_CONSUMED"));
    assertEquals(0, streams.get());
  }

  @Test
  void databaseExpiryAndInterruptedDeliveryNeverReplay() throws Exception {
    run("plan", null, Map.of());
    var ticket = run("verify", null, Map.of());
    try (var db = db()) {
      var audit = new ArchiveAudit(db, signed("verify", null, Map.of()));
      var receipt = audit.receipt("DELIVERY_PERMITTED", ticket.id());
      var details = new HashMap<String, Object>();
      receipt.properties().forEach(e -> details.put(e.getKey(), e.getValue()));
      details.put("ticketExpiresAt", audit.now().minusSeconds(1).toString());
      audit.append("DELIVERY_PERMITTED", ticket.id(), details);
      audit.commit();
    }
    assertThrows(SecurityException.class, () -> run("deliver", ticket, Map.of()));
    assertEquals(0, count("DELIVERY_PERMIT_CONSUMED"));
    assertEquals(0, streams.get());
  }

  @Test
  void lostCommitAcknowledgementConsultsPrimaryWithoutRestart() throws Exception {
    run("plan", null, Map.of());
    var ticket = run("verify", null, Map.of());
    var first = new AtomicBoolean(true);
    var flaky =
        new ArchiveCase(
            () -> {
              var db = db();
              if (!first.compareAndSet(true, false)) return db;
              return (Connection)
                  java.lang.reflect.Proxy.newProxyInstance(
                      getClass().getClassLoader(),
                      new Class[] {Connection.class},
                      (p, m, args) -> {
                        var result = m.invoke(db, args);
                        if (m.getName().equals("commit"))
                          throw new SQLException("Simulated connection loss");
                        return result;
                      });
            },
            documents,
            (a, files) -> fail("stream forbidden"));
    assertThrows(
        SQLException.class,
        () -> flaky.execute("deliver", signed("deliver", ticket.id(), Map.of()), ticket.secret()));
    assertEquals(1, count("DELIVERY_PERMIT_CONSUMED"));
    assertEquals(1, count("DELIVERY_FAILED"));
    assertThrows(SecurityException.class, () -> run("deliver", ticket, Map.of()));
    assertEquals(0, count("STREAM_STARTED"));
  }

  @Test
  void manualRepresentativeFailureNeedsReviewedReplacement() throws Exception {
    Map<String, Object> manual =
        Map.of(
            "role",
            "GLOBAL_ADMIN",
            "webEmailMfa",
            true,
            "verificationMethod",
            "MANUAL_AUTHORITY",
            "authority",
            "CURRENT_REPRESENTATIVE");
    run("plan", null, manual);
    var ticket = run("verify", null, manual);
    fail.set(true);
    assertThrows(java.io.IOException.class, () -> run("deliver", ticket, manual));
    assertEquals(1, count("DELIVERY_FAILED"));
    assertThrows(SecurityException.class, () -> run("deliver", ticket, manual));
    assertThrows(SecurityException.class, () -> run("verify", null, manual));
    var reviewed = new HashMap<>(manual);
    reviewed.put("noPriorDeliveryVerified", true);
    assertNotEquals(ticket.id(), run("verify", null, reviewed).id());
    assertThrows(SecurityException.class, () -> run("deliver", ticket, manual));
    assertEquals(1, streams.get());
  }
}
