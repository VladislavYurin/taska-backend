package ru.taska.billing;

import static ru.taska.billing.CatalogErrors.fail;
import static ru.taska.billing.CatalogErrors.invalid;

import com.google.protobuf.InvalidProtocolBufferException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.UUID;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.billing.commercial.CommercialReadiness;
import ru.taska.exception.DomainStatus;
import ru.taska.r2dbc.TenantTransactionExecutor;

/** Текущие реквизиты компании отделены от неизменяемой истории выставленных счетов. */
public final class BillingProfiles {
  private final TenantTransactionExecutor transactions;
  private final FinancialAccess access;
  private final CommercialReadiness commercial;

  public BillingProfiles(
      TenantTransactionExecutor transactions,
      SubscriptionDependencies.FinancialReadAuthority authority,
      CommercialReadiness commercial) {
    this.transactions = transactions;
    this.access = new FinancialAccess(authority);
    this.commercial = commercial;
  }

  private static UUID uuid(String text) {
    try {
      UUID value = UUID.fromString(text);
      if (!value.toString().equals(text)) throw invalid();
      return value;
    } catch (IllegalArgumentException ex) {
      throw invalid();
    }
  }

  private static byte[] hash(String version, BuyerDetails buyer) {
    try {
      var md = MessageDigest.getInstance("SHA-256");
      md.update(version.getBytes(StandardCharsets.US_ASCII));
      md.update((byte) 0);
      return md.digest(buyer.toByteArray());
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  public Mono<BillingProfile> get(GetBillingProfileRpcRequest request) {
    UUID tenant = uuid(request.getTenantId());
    return access
        .authorize(tenant, "getBillingProfile", false)
        .flatMap(v -> transactions.execute(db -> load(db, tenant)))
        .flatMap(
            profile ->
                profile.hasBuyer()
                    ? commercial
                        .options(profile.getBuyer())
                        .map(
                            options -> profile.toBuilder().addAllConfiguredOptions(options).build())
                        .onErrorReturn(profile.toBuilder().setPolicyUnavailable(true).build())
                    : Mono.just(profile));
  }

  private record Update(
      UUID tenant, UUID actor, UUID key, byte[] digest, String version, BuyerDetails buyer) {}

  public Mono<BillingProfile> put(PutBillingProfileRpcRequest request) {
    UUID tenant = uuid(request.getTenantId());
    return access
        .authorize(tenant, "putBillingProfile", true)
        .flatMap(
            v -> {
              var buyer = request.getBuyer();
              InvoiceStore.validateBuyer(buyer);
              String version = request.getMutation().getExpectedVersion();
              if (!version.matches("0|[1-9][0-9]{0,18}")) throw invalid();
              var update =
                  new Update(
                      tenant,
                      uuid(v.actorId()),
                      uuid(request.getMutation().getIdempotencyKey()),
                      hash(version, buyer),
                      version,
                      buyer);
              // A retry never depends on current merchant availability or the list of configured
              // markets.
              return transactions
                  .execute(db -> replay(db, tenant, update.actor(), update.key(), update.digest()))
                  .switchIfEmpty(
                      Mono.defer(
                          () ->
                              commercial
                                  .options(buyer)
                                  .flatMap(options -> write(update, options))));
            });
  }

  private Mono<BillingProfile> write(Update update, java.util.List<BillingOption> options) {
    if (options.isEmpty())
      return Mono.error(fail(DomainStatus.FAILED_PRECONDITION, "CAPABILITY_DISABLED"));
    return access
        .authorize(update.tenant(), "putBillingProfile", true)
        .flatMap(current -> transactions.execute(db -> apply(db, update, options)));
  }

  private Mono<BillingProfile> apply(
      DatabaseClient db, Update u, java.util.List<BillingOption> options) {
    var fresh =
        load(db, u.tenant())
            .flatMap(
                previous -> {
                  if (!u.version().equals(previous.getVersion()))
                    return Mono.error(fail(DomainStatus.ABORTED, "VERSION_CONFLICT"));
                  var next = Math.incrementExact(Long.parseLong(previous.getVersion()));
                  var profile =
                      previous.toBuilder()
                          .setBuyer(u.buyer())
                          .setVersion(Long.toString(next))
                          .addAllConfiguredOptions(options)
                          .build();
                  return save(db, u.tenant(), u.actor(), u.key(), u.digest(), profile);
                });
    return lock(db, u.tenant())
        .then(replay(db, u.tenant(), u.actor(), u.key(), u.digest()))
        .switchIfEmpty(fresh);
  }

  static Mono<Void> lock(DatabaseClient db, UUID tenant) {
    return db.sql("SELECT tenant_id FROM taska.subscriptions WHERE tenant_id=:t FOR UPDATE")
        .bind("t", tenant)
        .fetch()
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")))
        .then();
  }

  static Mono<BillingProfile> load(DatabaseClient db, UUID tenant) {
    return db.sql(
            """
            SELECT s.ownership_transfer_id,p.version,p.buyer
            FROM taska.subscriptions s LEFT JOIN taska.billing_profiles p USING(tenant_id)
            WHERE s.tenant_id=:t
            """)
        .bind("t", tenant)
        .map(
            (row, meta) -> {
              if (row.get("ownership_transfer_id", UUID.class) != null)
                throw fail(DomainStatus.ABORTED, "OWNERSHIP_TRANSFER_PENDING");
              Long version = row.get("version", Long.class);
              byte[] buyer = row.get("buyer", byte[].class);
              var profile =
                  BillingProfile.newBuilder()
                      .setTenantId(tenant.toString())
                      .setVersion(version == null ? "0" : version.toString());
              try {
                if (buyer != null) profile.setBuyer(BuyerDetails.parseFrom(buyer));
                return profile.build();
              } catch (InvalidProtocolBufferException e) {
                throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
              }
            })
        .one()
        .switchIfEmpty(Mono.error(fail(DomainStatus.NOT_FOUND, "RESOURCE_NOT_FOUND")));
  }

  static CreateInvoiceRequest bind(BillingProfile profile, CreateInvoiceRequest request) {
    if (request.hasBillingProfileVersion()
        && !profile.getVersion().equals(request.getBillingProfileVersion()))
      throw fail(DomainStatus.ABORTED, "VERSION_CONFLICT");
    if (!profile.hasBuyer()) {
      if (!profile.getVersion().equals("0") || !request.hasBuyer())
        throw fail(DomainStatus.FAILED_PRECONDITION, "BILLING_PROFILE_REQUIRED");
      return request;
    }
    if (request.hasBuyer() && !request.getBuyer().equals(profile.getBuyer()))
      throw fail(DomainStatus.ABORTED, "VERSION_CONFLICT");
    return request.toBuilder()
        .setBuyer(profile.getBuyer())
        .setBillingProfileVersion(profile.getVersion())
        .build();
  }

  private static Mono<BillingProfile> replay(
      DatabaseClient db, UUID tenant, UUID actor, UUID key, byte[] digest) {
    return db.sql(
            """
            SELECT r.request_hash,r.response,s.ownership_transfer_id
            FROM taska.billing_profile_receipts r JOIN taska.subscriptions s USING(tenant_id)
            WHERE r.tenant_id=:t AND r.actor_id=:actor AND r.key=:key
            """)
        .bind("t", tenant)
        .bind("actor", actor)
        .bind("key", key)
        .map(
            (r, m) -> {
              if (r.get("ownership_transfer_id", UUID.class) != null)
                throw fail(DomainStatus.ABORTED, "OWNERSHIP_TRANSFER_PENDING");
              if (!MessageDigest.isEqual(digest, r.get("request_hash", byte[].class)))
                throw fail(DomainStatus.ALREADY_EXISTS, "IDEMPOTENCY_CONFLICT");
              try {
                return BillingProfile.parseFrom(r.get("response", byte[].class));
              } catch (InvalidProtocolBufferException e) {
                throw fail(DomainStatus.UNAVAILABLE, "DEPENDENCY_UNAVAILABLE");
              }
            })
        .one();
  }

  private static Mono<BillingProfile> save(
      DatabaseClient db, UUID tenant, UUID actor, UUID key, byte[] digest, BillingProfile profile) {
    return db.sql(
            """
            INSERT INTO taska.billing_profiles(tenant_id,version,buyer) VALUES(:t,:v,:buyer)
            ON CONFLICT(tenant_id) DO UPDATE SET version=excluded.version,buyer=excluded.buyer,updated_at=clock_timestamp()
            """)
        .bind("t", tenant)
        .bind("v", Long.parseLong(profile.getVersion()))
        .bind("buyer", profile.getBuyer().toByteArray())
        .then()
        .then(
            db.sql(
                    """
                    INSERT INTO taska.billing_profile_receipts(tenant_id,actor_id,key,request_hash,response)
                    VALUES(:t,:a,:k,:hash,:response)
                    """)
                .bind("t", tenant)
                .bind("a", actor)
                .bind("k", key)
                .bind("hash", digest)
                .bind("response", profile.toByteArray())
                .then())
        .thenReturn(profile);
  }

  static Mono<Void> clear(DatabaseClient db, UUID tenant) {
    return db.sql("DELETE FROM taska.billing_profile_receipts WHERE tenant_id=:t")
        .bind("t", tenant)
        .then()
        .then(
            db.sql(
                    """
                    UPDATE taska.billing_profiles SET version=version+1,buyer=NULL,updated_at=clock_timestamp()
                    WHERE tenant_id=:t
                    """)
                .bind("t", tenant)
                .then());
  }
}
