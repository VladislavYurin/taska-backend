package ru.taska.billing.fixtures;

import java.util.Map;
import java.util.Set;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.taska.billing.payment.PaymentProvider;
import ru.taska.billing.payment.PaymentProviderRegistry;

/** Исключительно test classpath; собственный harness явно добавляет fixture JAR. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.owned-fixture.autopay", havingValue = "true")
public class OwnedAutopayConfiguration {
  @Bean OwnedAutopayProvider ownedAutopayProvider() { return new OwnedAutopayProvider(); }
  @Bean
  @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean(OwnedAutopayControl.class)
  OwnedAutopayControl ownedAutopayControl(OwnedAutopayProvider provider) {
    return new OwnedAutopayControl(provider);
  }
  @Bean PaymentProviderRegistry ownedAutopayRegistry(OwnedAutopayProvider provider) {
    var identity = new PaymentProviderRegistry.Identity("stripe",
        new PaymentProvider.Merchant("owned", PaymentProvider.Environment.TEST));
    return new PaymentProviderRegistry(Map.of(identity,
        new PaymentProviderRegistry.Registration(provider, Set.of("1", "2", "3", "4"))));
  }
}
