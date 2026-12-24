package ru.taska.billing.fixtures;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Mono;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.SavedMethodProvider;

/** Только test classpath: отдельная модель PSP без сетевых credentials и возможности списания. */
public final class OwnedAutopayProvider implements PaymentProvider, SavedMethodProvider {
  public final AtomicInteger begins = new AtomicInteger();
  public volatile boolean offline;
  public volatile boolean ready = true;
  public volatile boolean domainFailure;
  public Runnable afterActive = () -> {};
  public volatile boolean loseBeginResponse;
  public volatile boolean revoked;
  private final Map<UUID, Owner> owners = new ConcurrentHashMap<>();
  private final Map<UUID, Merchant> merchants = new ConcurrentHashMap<>();
  private final Map<UUID, Boolean> approved = new ConcurrentHashMap<>();

  public void approve(UUID id) { approved.put(id, true); }
  private <T> Mono<T> online(T value) {
    if (domainFailure) return Mono.error(new ru.taska.exception.DomainException(
        ru.taska.exception.DomainStatus.INVALID_ARGUMENT, "private-provider-response", Map.of("code", "PRIVATE_PROVIDER_CODE")));
    return offline ? Mono.error(new IllegalStateException("private-provider-response")) : Mono.just(value);
  }
  private Setup setup(UUID id) {
    return new Setup("setup-private-" + id, "https://owned-provider.invalid/setup/" + id,
        Instant.parse("2099-01-01T00:00:00Z"));
  }
  @Override public Mono<Boolean> recurringReady(Merchant merchant) { return online(ready); }
  @Override public Mono<Setup> begin(Merchant merchant, Owner owner, UUID id, String key) {
    return Mono.defer(() -> {
      begins.incrementAndGet(); owners.put(id, owner); merchants.put(id, merchant);
      if (loseBeginResponse) return Mono.error(new IllegalStateException("private-lost-response"));
      return online(setup(id));
    });
  }
  @Override public Mono<Setup> find(Merchant merchant, Owner owner, UUID id) {
    return owners.containsKey(id) ? online(setup(id)) : Mono.empty();
  }
  @Override public Mono<Proof> inspect(Merchant merchant, Owner owner, UUID id, String reference) {
    if (!owners.containsKey(id)) return Mono.empty();
    return online(new Proof(id, owners.get(id), merchants.get(id), revoked ? SavedMethodProvider.State.REVOKED
        : approved.getOrDefault(id, false) ? SavedMethodProvider.State.ACTIVE : SavedMethodProvider.State.PENDING,
        new SavedMethod("private-customer-" + id, "private-method-" + id), "4242"));
  }
  @Override public Mono<Boolean> active(Merchant merchant, Owner owner, SavedMethod method) {
    var id = UUID.fromString(method.customerReference().substring("private-customer-".length()));
    return online(!revoked && owner.equals(owners.get(id)) && merchant.equals(merchants.get(id))
        && approved.getOrDefault(id, false) && method.methodReference().equals("private-method-" + id)).doOnNext(value -> afterActive.run());
  }
  @Override public String hostedDomain() { return "owned-provider.invalid"; }
  @Override public Mono<Capabilities> capabilities(Merchant merchant) {
    return online(new Capabilities(false, true, false, false, true, true));
  }
  private static <T> Mono<T> prohibited() { return Mono.error(new AssertionError("Списание запрещено в fixture")); }
  @Override public Mono<Checkout> createCheckout(Merchant m, Invoice i, UUID op, String key) { return prohibited(); }
  @Override public Mono<Payment> fetchPayment(Merchant m, String id) { return prohibited(); }
  @Override public Mono<Refund> refund(Merchant m, String id, Money amount, UUID op, String key) { return prohibited(); }
  @Override public Mono<VerifiedEvent> verifyWebhook(Merchant m, byte[] raw, String signature) { return prohibited(); }
}
