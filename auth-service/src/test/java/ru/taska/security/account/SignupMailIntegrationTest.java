package ru.taska.security.account;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.Base64;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import reactor.core.publisher.Flux;
import ru.taska.AbstractIT;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.entity.User;
import ru.taska.entity.UserStatus;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.repository.UserRepository;
import ru.taska.security.config.JwtProperties;
import ru.taska.security.tenant.InvitationRegistrationFixture;
import ru.taska.service.AuthService;
import ru.taska.service.EmailSignupService;
import ru.taska.transport.kafka.OutboxEventScheduler;

@Import({SignupMailIntegrationTest.Config.class, InvitationRegistrationFixture.class})
@TestPropertySource(properties = {"taska.signup.enabled=true", "taska.signup.cleanup-interval=1d"})
class SignupMailIntegrationTest extends AbstractIT {
  private static final Duration WAIT = Duration.ofSeconds(15);

  @TestConfiguration
  static class Config {
    @Bean
    SignupMail mail(DatabaseClient db, JwtProperties jwt) {
      String key = Base64.getEncoder().encodeToString(new byte[32]);
      return new SignupMail(db, new AccountSecurityKeys("owned:" + key, "owned"), jwt);
    }
  }

  @Autowired SignupMail mail;
  @Autowired InvitationRegistrationFixture invitations;
  @Autowired EmailSignupService signup;
  @Autowired AuthService auth;
  @Autowired UserRepository users;
  @Autowired DatabaseClient db;
  @MockitoBean OutboxEventScheduler scheduler;
  private final String address = UUID.randomUUID() + "@example.test";

  private void register() {
    signup.signup(address, "Owned", UUID.randomUUID().toString(), "signup").block(WAIT);
  }

  private UUID id() {
    return users.findByEmail(address).block(WAIT).getId();
  }

  private PreparePrivateDeliveryRequest request() {
    return request(id());
  }

  private PreparePrivateDeliveryRequest request(UUID user) {
    return db.sql("SELECT * FROM taska.signup_mail WHERE user_id=:u").bind("u", user)
        .map((r, m) -> PreparePrivateDeliveryRequest.newBuilder()
            .setDeliveryId(UUID.randomUUID().toString())
            .setPurpose(PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION)
            .setEventId(r.get("event_id").toString())
            .setIdentityId(r.get("identity_id").toString())
            .setSecretRef(r.get("secret_ref").toString()).build()).one().block(WAIT);
  }

  private void inactive(PreparePrivateDeliveryRequest q) {
    var p = mail.prepare(q).block(WAIT);
    assertFalse(p.getActive());
    assertTrue(p.getEmail().isEmpty() && p.getSecret().isEmpty());
  }

  @Test
  void retryIsStableResendSupersedesAndConcurrentActivationConsumesOnce() {
    register();
    var first = request();
    var prepared = mail.prepare(first).block(WAIT);
    assertEquals(PreparedPrivateDelivery.ConfirmationKind.SIGNUP, prepared.getConfirmationKind());
    assertTrue(prepared.getActive() && prepared.getSecret().length() == 43);
    assertTrue(prepared.getSecret().equals(mail.prepare(first).block(WAIT).getSecret()));
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.outbox_events WHERE aggregate_id=:u")
        .bind("u", id()).mapValue(Long.class).one().block(WAIT));
    inactive(first.toBuilder().setEventId(UUID.randomUUID().toString()).build());
    inactive(first.toBuilder().setSecretRef(UUID.randomUUID().toString()).build());
    inactive(first.toBuilder().setPurpose(PrivateDeliveryPurpose.ADMIN_LOGIN).build());
    assertThrows(DomainException.class, this::register);
    db.sql("UPDATE taska.signup_rate_limits SET started_at=now()-interval '61 seconds' WHERE bucket=:b")
        .bind("b", "email:" + AccountSecurityKeys.sha(address)).fetch().rowsUpdated().block(WAIT);
    db.sql("UPDATE taska.invite_tokens SET created_at=now()-interval '61 seconds' WHERE user_id=:u")
        .bind("u", id()).fetch().rowsUpdated().block(WAIT);
    register();
    inactive(first);
    assertThrows(DomainException.class, () -> auth.previewInvitation(prepared.getSecret()).block(WAIT));
    var second = request();
    var current = mail.prepare(second).block(WAIT);
    var results = Flux.range(0, 2).flatMap(i ->
        auth.setPasswordByToken("activation", current.getSecret(), "OwnedSignup1!Password")
            .thenReturn(true).onErrorReturn(DomainException.class, false)).collectList().block(WAIT);
    assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
    assertTrue(db.sql("SELECT contact_version=free_verified_contact_version FROM taska.users WHERE id=:u")
        .bind("u", id()).mapValue(Boolean.class).one().block(WAIT));
    inactive(second);
  }

  @Test
  void changedContactRevokesBothUnsentAndPreviouslyPreparedActivation() {
    register();
    var q = request();
    String proof = mail.prepare(q).block(WAIT).getSecret();
    db.sql("UPDATE taska.users SET contact_version=contact_version+1 WHERE id=:u")
        .bind("u", id()).fetch().rowsUpdated().block(WAIT);
    inactive(q);
    assertThrows(DomainException.class, () -> auth.previewInvitation(proof).block(WAIT));
  }

  @Test
  void claimedJobSurvivesLostReceiptAndStopsAfterAcknowledgement() {
    register();
    var event = UUID.fromString(request().getEventId());
    var job = mail.claim().filter(d -> d.event().equals(event)).single().block(WAIT);
    assertTrue(mail.claim().filter(d -> d.event().equals(event)).collectList().block(WAIT).isEmpty());
    db.sql("UPDATE taska.signup_mail SET enqueue_after=now() WHERE user_id=:u")
        .bind("u", id()).fetch().rowsUpdated().block(WAIT);
    assertEquals(job, mail.claim().filter(d -> d.event().equals(event)).single().block(WAIT));
    mail.acknowledge(job).block(WAIT);
    assertTrue(mail.claim().filter(d -> d.event().equals(event)).collectList().block(WAIT).isEmpty());
    db.sql("UPDATE taska.signup_mail SET expires_at=now() WHERE user_id=:u")
        .bind("u", id()).fetch().rowsUpdated().block(WAIT);
    inactive(request());
    mail.prune().block(WAIT);
    assertNull(request());
  }

  @Test
  void activeAccountGetsSignInOnlyAndBlockingCancelsDelivery() {
    users.save(User.builder().email(address).displayName("Original").status(UserStatus.ACTIVE).build()).block(WAIT);
    register();
    var q = request();
    var p = mail.prepare(q).block(WAIT);
    assertTrue(p.getActive() && p.getSecret().isEmpty());
    assertEquals(PreparedPrivateDelivery.ConfirmationKind.EXISTING_ACCOUNT, p.getConfirmationKind());
    assertEquals("Original", users.findByEmail(address).block(WAIT).getDisplayName());
    db.sql("UPDATE taska.users SET status='BLOCKED',blocked_from_status='ACTIVE' WHERE id=:u")
        .bind("u", id()).fetch().rowsUpdated().block(WAIT);
    inactive(q);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void publicSignupLeavesPendingTenantInvitationForOriginalPassword(boolean expired) throws Exception {
    UUID tenant = UUID.randomUUID(), invitation = UUID.randomUUID();
    String grant = invitations.stage(tenant, invitation, address).block(WAIT).getGrantId();
    String password = "OwnedInvitation1!Password";
    invitations.register(tenant, grant, password).block(WAIT);
    UUID user = id();
    if (expired) {
      db.sql("UPDATE taska.tenant_invitation_registration_grants SET expires_at=now() WHERE id=:id")
          .bind("id", UUID.fromString(grant)).then().block(WAIT);
    }

    register();
    assertNull(request(user));
    assertEquals(0L, db.sql("SELECT count(*) FROM taska.invite_tokens WHERE user_id=:u")
        .bind("u", user).mapValue(Long.class).one().block(WAIT));
    assertEquals(UserStatus.INVITED, users.findById(user).block(WAIT).getStatus());
    assertEquals(DomainStatus.RESOURCE_EXHAUSTED, assertThrows(DomainException.class, this::register).getStatus());

    String retry = expired ? invitations.stage(tenant, invitation, address).block(WAIT).getGrantId() : grant;
    invitations.register(tenant, retry, password).block(WAIT);
    assertEquals(user.toString(), invitations.activate(tenant, invitation, retry, user).block(WAIT).getUserId());
    assertEquals(UserStatus.ACTIVE, users.findById(user).block(WAIT).getStatus());
  }

  @Test
  void publicSignupStillResendsAnOrdinaryInvitation() {
    users.save(User.builder().email(address).displayName("Invited").status(UserStatus.INVITED).build()).block(WAIT);
    register();
    var p = mail.prepare(request()).block(WAIT);
    assertTrue(p.getActive());
    assertEquals(PreparedPrivateDelivery.ConfirmationKind.INVITATION, p.getConfirmationKind());
    assertEquals("INVITATION", auth.previewInvitation(p.getSecret()).block(WAIT).kind());
  }

  private UUID registerAnother() {
    String email = UUID.randomUUID() + "@example.test";
    signup.signup(email, "Owned", UUID.randomUUID().toString(), "signup").block(WAIT);
    return users.findByEmail(email).block(WAIT).getId();
  }

  @Test
  void pruneSkipsLockedExpiryAndLeavesOtherDeliveriesAvailable() throws Exception {
    register();
    UUID locked = id(), expired = registerAnother(), live = registerAnother();
    db.sql("UPDATE taska.signup_mail SET expires_at=now() WHERE user_id IN (:locked,:expired)")
        .bind("locked", locked).bind("expired", expired).then().block(WAIT);
    try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
         var statement = connection.prepareStatement("SELECT user_id FROM taska.signup_mail WHERE user_id=? FOR UPDATE")) {
      connection.setAutoCommit(false);
      statement.setObject(1, locked);
      try (var rows = statement.executeQuery()) {
        assertTrue(rows.next());
      }
      mail.prune().block(Duration.ofSeconds(3));
      assertNotNull(request(locked));
      assertNull(request(expired));
      UUID event = UUID.fromString(request(live).getEventId());
      assertNotNull(mail.claim().filter(d -> d.event().equals(event)).single().block(WAIT));
      connection.rollback();
    }
    mail.prune().block(WAIT);
    assertNull(request(locked));
  }

  @Test
  void queueFailureRollsBackUserAndToken() {
    db.sql("CREATE FUNCTION taska.refuse_signup() RETURNS trigger LANGUAGE plpgsql AS $$ "
        + "BEGIN RAISE EXCEPTION 'injected'; END $$").fetch().rowsUpdated().block(WAIT);
    try {
      db.sql("CREATE TRIGGER refuse_signup BEFORE INSERT ON taska.signup_mail "
          + "FOR EACH ROW EXECUTE FUNCTION taska.refuse_signup()").fetch().rowsUpdated().block(WAIT);
      assertThrows(org.springframework.dao.DataAccessException.class, this::register);
      assertNull(users.findByEmail(address).block(WAIT));
    } finally {
      db.sql("DROP FUNCTION taska.refuse_signup() CASCADE").fetch().rowsUpdated().block(WAIT);
    }
    register();
    assertNotNull(request());
  }
}
