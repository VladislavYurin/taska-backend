package ru.taska.security.notification;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import mapper.GrpcExceptionMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.grpc.server.service.GrpcService;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.api.b2b.v1.ActivateInvitationAccountRequest;
import ru.taska.api.b2b.v1.CredentialKind;
import ru.taska.api.b2b.v1.ExistingInvitationSession;
import ru.taska.api.b2b.v1.InvitationInvitee;
import ru.taska.api.b2b.v1.InvitationRegistrationGrant;
import ru.taska.api.b2b.v1.ReactorInvitationRegistrationServiceGrpc;
import ru.taska.api.b2b.v1.RegisterInvitationAccountRequest;
import ru.taska.api.b2b.v1.ResolveInvitationInviteeRequest;
import ru.taska.api.b2b.v1.StageInvitationRegistrationRequest;
import ru.taska.entity.Credential;
import ru.taska.entity.HashingAlgorithm;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.PasswordHashService;
import ru.taska.security.tenant.RpcContextBridge;
import ru.taska.security.tenant.VerifiedTenantContext;
import ru.taska.util.DirectoryInput;
import ru.taska.util.PasswordValidator;

/** Регистрация по разрешению одного приглашения и проверка получателя у владельца аккаунта. */
@GrpcService
@Profile("tenant-storage")
public class InvitationRegistrationRpc
    extends ReactorInvitationRegistrationServiceGrpc.InvitationRegistrationServiceImplBase {
  private final DatabaseClient db;
  private final TransactionalOperator transactions;
  private final DirectoryInput input;
  private final PasswordValidator validator;
  private final PasswordHashService passwords;

  public InvitationRegistrationRpc(DatabaseClient db,
      @Qualifier("transactionalOperator") TransactionalOperator transactions,
      DirectoryInput input, PasswordValidator validator, PasswordHashService passwords) {
    this.db = db;
    this.transactions = transactions;
    this.input = input;
    this.validator = validator;
    this.passwords = passwords;
  }

  @Override
  public Mono<InvitationRegistrationGrant> stage(Mono<StageInvitationRegistrationRequest> request) {
    return inbound(request.flatMap(q -> authority("tenant-service", "stageInvitationRegistration")
        .flatMap(tenant -> {
          UUID invitation = uuid(q.getInvitationId()), version = uuid(q.getTokenVersion());
          Instant end = Instant.parse(q.getExpiresAt());
          Instant now = Instant.now();
          if (!now.isBefore(end) || end.isAfter(now.plusSeconds(600))) return Mono.error(invalid());
          return db.sql("""
              INSERT INTO taska.tenant_invitation_registration_grants (id,tenant_id,invitation_id,token_version,email,expires_at)
              VALUES (:id,:tenant,:invite,:version,:email,:expires)
              ON CONFLICT (tenant_id,invitation_id,token_version) DO UPDATE
                SET expires_at=greatest(taska.tenant_invitation_registration_grants.expires_at,excluded.expires_at)
                WHERE taska.tenant_invitation_registration_grants.email=excluded.email
              RETURNING id
              """).bind("id", UUID.randomUUID()).bind("tenant", tenant).bind("invite", invitation)
              .bind("version", version).bind("email", input.email(q.getRecipientEmail()))
              .bind("expires", end.atOffset(ZoneOffset.UTC)).map((r, m) -> grant(r.get("id", UUID.class)))
              .one().switchIfEmpty(Mono.error(invalid()));
        })));
  }

  @Override
  public Mono<InvitationRegistrationGrant> register(Mono<RegisterInvitationAccountRequest> request) {
    return inbound(request.flatMap(q -> authority("api-gateway", "registerInvitationAccount")
        .flatMap(tenant -> {
          if (!q.getTermsAccepted() || q.getDisplayName().isBlank()) return Mono.error(invalid());
          validator.validateForInvitation(q.getPassword());
          UUID id = uuid(q.getGrantId());
          return Mono.fromCallable(() -> passwords.encode(q.getPassword(), HashingAlgorithm.ARGON2))
              .subscribeOn(Schedulers.boundedElastic())
              .flatMap(hash -> transactions.transactional(register(tenant, id, q.getDisplayName(), q.getPassword(), hash)));
        })));
  }

  private Mono<InvitationRegistrationGrant> register(UUID tenant, UUID id, String displayName,
      String password, String hash) {
    return db.sql("""
            SELECT email,used_user_id FROM taska.tenant_invitation_registration_grants
            WHERE tenant_id=:tenant AND id=:id AND (expires_at>clock_timestamp() OR used_user_id IS NOT NULL)
            FOR UPDATE
            """).bind("tenant", tenant).bind("id", id).fetch().one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .flatMap(row -> {
          if (row.get("used_user_id") instanceof UUID existing)
            return verifyRegisteredPassword(existing, password).thenReturn(grant(id));
          String email = row.get("email").toString();
          String name = input.displayName(displayName, email);
          UUID user = UUID.randomUUID();
          return db.sql("""
                  INSERT INTO taska.users(id,email,display_name,status,created_via)
                  VALUES(:user,:email,:name,'INVITED','INVITATION') ON CONFLICT DO NOTHING RETURNING id
                  """).bind("user", user).bind("email", email).bind("name", name)
              .map((inserted, metadata) -> inserted.get("id", UUID.class)).one()
              .flatMap(created -> db.sql("""
                  INSERT INTO taska.credentials(user_id,credential_type,secret_hash,algo)
                  VALUES(:user,'PASSWORD',:hash,'ARGON2')
                  """).bind("user", created).bind("hash", hash).fetch().rowsUpdated().thenReturn(created))
              .switchIfEmpty(Mono.defer(() -> resumePendingAccount(tenant, id, password)))
              .flatMap(account -> db.sql("""
                  UPDATE taska.tenant_invitation_registration_grants
                  SET used_user_id=:user,terms_accepted_at=clock_timestamp()
                  WHERE tenant_id=:tenant AND id=:id AND used_user_id IS NULL
                    AND expires_at>clock_timestamp()
                  """).bind("user", account).bind("tenant", tenant).bind("id", id).fetch().rowsUpdated())
              .flatMap(updated -> updated == 1L ? Mono.just(grant(id))
                  : Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
        });
  }

  /** Новый grant подтверждает адрес получателя, а исходный пароль подтверждает владение аккаунтом. */
  private Mono<UUID> resumePendingAccount(UUID tenant, UUID grantId, String password) {
    return db.sql("""
            SELECT u.id FROM taska.tenant_invitation_registration_grants requested
            JOIN taska.users u ON lower(btrim(u.email))=requested.email
            WHERE requested.tenant_id=:tenant AND requested.id=:grant
              AND requested.used_user_id IS NULL AND requested.expires_at>clock_timestamp()
              AND u.status='INVITED' AND u.created_via='INVITATION' AND u.account_deleted_at IS NULL
              AND EXISTS (SELECT 1 FROM taska.tenant_invitation_registration_grants previous
                WHERE previous.used_user_id=u.id AND previous.email=requested.email
                  AND previous.activated_at IS NULL)
            FOR UPDATE OF u
            """).bind("tenant", tenant).bind("grant", grantId)
        .map((row, metadata) -> row.get("id", UUID.class)).one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED")))
        .flatMap(user -> verifyRegisteredPassword(user, password).thenReturn(user));
  }

  private Mono<Void> verifyRegisteredPassword(UUID user, String password) {
    return db.sql("""
            SELECT secret_hash,algo FROM taska.credentials
            WHERE user_id=:user AND credential_type='PASSWORD'
            """).bind("user", user)
        .map((r, m) -> Credential.builder().secretHash(r.get("secret_hash", String.class))
            .algo(HashingAlgorithm.valueOf(r.get("algo", String.class))).build())
        .one().flatMap(credential -> passwords.matches(credential, password))
        .defaultIfEmpty(false)
        .flatMap(matches -> matches ? Mono.empty()
            : Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED")));
  }

  @Override
  public Mono<InvitationInvitee> resolveInvitee(Mono<ResolveInvitationInviteeRequest> request) {
    return inbound(request.flatMap(q -> authority("tenant-service", "resolveInvitationInvitee")
        .flatMap(tenant -> {
          String email = input.email(q.getRecipientEmail());
          return switch (q.getProofCase()) {
            case WEB_SESSION -> webInvitee(q.getWebSession(), email);
            case REGISTRATION_GRANT_ID -> registeredInvitee(tenant, uuid(q.getInvitationId()),
                uuid(q.getTokenVersion()), uuid(q.getRegistrationGrantId()), email);
            default -> Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"));
          };
        })));
  }

  private Mono<InvitationInvitee> webInvitee(ExistingInvitationSession auth, String email) {
    UUID user = uuid(auth.getUserId()), session = uuid(auth.getSessionId());
    boolean global = auth.getCredentialKind() == CredentialKind.CREDENTIAL_KIND_WEB_GLOBAL;
    if (!global && auth.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
      return Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED"));
    return db.sql("""
            SELECT u.id,u.display_name,u.email FROM taska.users u
            JOIN taska.web_sessions w ON w.user_id=u.id AND w.auth_version=u.auth_version
            WHERE u.id=:user AND u.auth_version::text=:generation AND u.status='ACTIVE'
              AND u.account_deleted_at IS NULL AND w.state='ACTIVE' AND w.expires_at>clock_timestamp()
              AND ((:global AND w.id=:session) OR (NOT :global AND EXISTS (
                SELECT 1 FROM taska.tenant_sessions s WHERE s.id=:session AND s.web_session_id=w.id
                  AND s.user_id=u.id AND s.revoked_at IS NULL AND s.expires_at>clock_timestamp())))
            """).bind("user", user).bind("session", session).bind("generation", auth.getAccountGeneration())
        .bind("global", global).map((r, m) -> invitee(r)).one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED")))
        .flatMap(found -> email.equals(input.email(found.getEmail()))
            ? Mono.just(found.toBuilder().setEmail(email).build())
            : Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "INVITATION_EMAIL_MISMATCH")));
  }

  private Mono<InvitationInvitee> registeredInvitee(UUID tenant, UUID invitation, UUID version,
      UUID grantId, String email) {
    return db.sql("""
            SELECT u.id,u.display_name,u.email
            FROM taska.tenant_invitation_registration_grants g JOIN taska.users u ON u.id=g.used_user_id
            WHERE g.tenant_id=:tenant AND g.invitation_id=:invite AND g.token_version=:version
              AND g.id=:id AND g.email=:email AND u.email=g.email AND u.account_deleted_at IS NULL
              AND u.status IN ('INVITED','ACTIVE')
            """).bind("tenant", tenant).bind("invite", invitation).bind("version", version)
        .bind("id", grantId).bind("email", email).map((r, m) -> invitee(r)).one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.UNAUTHENTICATED, "AUTHENTICATION_REQUIRED")));
  }

  @Override
  public Mono<InvitationInvitee> activate(Mono<ActivateInvitationAccountRequest> request) {
    return inbound(request.flatMap(q -> authority("tenant-service", "activateInvitationAccount")
        .flatMap(tenant -> {
          UUID id = uuid(q.getGrantId()), invite = uuid(q.getInvitationId()), user = uuid(q.getUserId());
          return transactions.transactional(db.sql("""
                  SELECT g.email,g.activated_at,u.status,u.display_name,u.id
                  FROM taska.tenant_invitation_registration_grants g JOIN taska.users u ON u.id=g.used_user_id
                  WHERE g.tenant_id=:tenant AND g.invitation_id=:invite AND g.id=:id
                    AND u.id=:user AND u.account_deleted_at IS NULL AND u.email=g.email
                  FOR UPDATE OF g,u
                  """).bind("tenant", tenant).bind("invite", invite).bind("id", id).bind("user", user)
              .fetch().one().switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
              .flatMap(row -> {
                var response = InvitationInvitee.newBuilder().setUserId(user.toString())
                    .setDisplayName(row.get("display_name").toString()).setEmail(row.get("email").toString()).build();
                if (row.get("activated_at") != null)
                  return "ACTIVE".equals(row.get("status")) ? Mono.just(response)
                      : Mono.error(fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
                if (!Set.of("ACTIVE", "INVITED").contains(row.get("status")))
                  return Mono.error(fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED"));
                return db.sql("""
                        UPDATE taska.users SET status='ACTIVE',updated_at=clock_timestamp(),
                          free_verified_contact_version=CASE WHEN global_role='USER' AND status='INVITED'
                            THEN contact_version ELSE free_verified_contact_version END
                        WHERE id=:user
                        """)
                    .bind("user", user).fetch().rowsUpdated()
                    .then(db.sql("""
                        UPDATE taska.tenant_invitation_registration_grants SET activated_at=clock_timestamp()
                        WHERE id=:id
                        """).bind("id", id).fetch().rowsUpdated()).thenReturn(response);
              }));
        })));
  }

  private static Mono<UUID> authority(String issuer, String action) {
    return VerifiedTenantContext.current().map(c -> {
      var claims = RpcContextBridge.details(c).getContext();
      if (c.actorId() != null || c.tenantId() == null || !action.equals(c.action())
          || !Set.of("invitation:accept").equals(c.scopes())
          || claims.getCredentialKind() != CredentialKind.CREDENTIAL_KIND_SERVICE
          || !issuer.equals(claims.getIssuerService()) || !issuer.equals(claims.getServiceIdentity())
          || !"INVITATION_ACCEPTANCE".equals(claims.getServicePurpose()))
        throw fail(DomainStatus.PERMISSION_DENIED, "SCOPE_DENIED");
      return uuid(c.tenantId());
    });
  }

  private static InvitationInvitee invitee(io.r2dbc.spi.Row row) {
    return InvitationInvitee.newBuilder().setUserId(row.get("id", UUID.class).toString())
        .setDisplayName(row.get("display_name", String.class)).setEmail(row.get("email", String.class)).build();
  }

  private static InvitationRegistrationGrant grant(UUID id) {
    return InvitationRegistrationGrant.newBuilder().setGrantId(id.toString()).build();
  }

  private static UUID uuid(String text) {
    try {
      UUID value = UUID.fromString(text);
      if (value.toString().equals(text)) return value;
    } catch (IllegalArgumentException error) {
      throw invalid();
    }
    throw invalid();
  }

  private static DomainException invalid() {
    return fail(DomainStatus.INVALID_ARGUMENT, "VALIDATION_FAILED");
  }

  private static DomainException fail(DomainStatus status, String code) {
    return new DomainException(status, code, Map.of("code", code));
  }

  private static <T> Mono<T> inbound(Mono<T> operation) {
    return RpcContextBridge.inbound(operation)
        .onErrorMap(java.time.DateTimeException.class, error -> invalid())
        .onErrorMap(DomainException.class, GrpcExceptionMapper::toStatusRuntimeException)
        .onErrorMap(GrpcExceptionMapper::toGrpcStatus);
  }
}
