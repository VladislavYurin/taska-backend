package ru.taska.billing.commercial;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.*;
import ru.taska.capability.ManagedDomainReads;

/** Только приватное чтение коммерческих правил из Root через служебный контекст. */
public record ManagedMerchantSource(ManagedDomainReads reads)
    implements CommercialDependencies.ConfigurationSource {
  public Mono<MerchantConfigurationSnapshot> current() {
    return version(null);
  }

  public Mono<MerchantConfigurationSnapshot> version(String version) {
    return reads.service(
        "billing",
        "tenant-service",
        MerchantConfigurationServiceGrpc.getResolveMerchantConfigurationMethod()
            .getFullMethodName(),
        "resolveMerchantConfiguration",
        null,
        Set.of("read", "commercial:resolve"),
        ctx -> {
          var q = ResolveMerchantConfigurationRequest.newBuilder().setContext(ctx);
          if (version != null) q.setVersion(version);
          return q.build();
        },
        (q, auth) ->
            ReactorMerchantConfigurationServiceGrpc.newReactorStub(reads.channel("tenant-service"))
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .withInterceptors(auth)
                .resolveMerchantConfiguration(q));
  }
}
