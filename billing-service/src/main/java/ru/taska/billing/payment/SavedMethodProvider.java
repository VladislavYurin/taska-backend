package ru.taska.billing.payment;

import java.time.Instant;
import java.util.UUID;
import reactor.core.publisher.Mono;

/**
 * Доверенный port привязки без списания. Реализация обращается к PSP с серверными credentials,
 * проверяет merchant, tenant/ownerVersion, off-session пригодность и не доверяет странице возврата.
 * begin вызывается единственным durable claimant. find только восстанавливает прежнюю операцию:
 * новый setup или новый ключ после неизвестного результата создавать запрещено.
 */
public interface SavedMethodProvider {
  record Owner(UUID tenant, UUID owner, long version) {}
  record Setup(String reference, String address, Instant expiresAt) {
    @Override public String toString() { return "Setup[redacted]"; }
  }
  enum State { PENDING, ACTIVE, REVOKED }
  record Proof(UUID operation, Owner owner, PaymentProvider.Merchant merchant,
      State state, PaymentProvider.SavedMethod method, String lastFour) {
    @Override public String toString() { return "Proof[redacted]"; }
  }

  /** Первичная готовность merchant для recurring; ошибка связи не означает отсутствие методов. */
  Mono<Boolean> recurringReady(PaymentProvider.Merchant merchant);

  Mono<Setup> begin(PaymentProvider.Merchant merchant, Owner owner, UUID operation, String key);
  Mono<Setup> find(PaymentProvider.Merchant merchant, Owner owner, UUID operation);
  Mono<Proof> inspect(PaymentProvider.Merchant merchant, Owner owner, UUID operation, String reference);
  Mono<Boolean> active(PaymentProvider.Merchant merchant, Owner owner, PaymentProvider.SavedMethod method);
}
