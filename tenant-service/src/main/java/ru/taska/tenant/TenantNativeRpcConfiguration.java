package ru.taska.tenant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.taska.api.b2b.v1.ReactorBillingProvisioningServiceGrpc;
import ru.taska.api.b2b.v1.ReactorBillingServiceGrpc;
import ru.taska.api.b2b.v1.ReactorWorkflowProvisioningServiceGrpc;
import ru.taska.capability.ManagedDomainReads;

/**
 * Production mTLS clients for the existing tenant creation saga; channels belong to managed reads.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "taska.rpc.context.enabled", havingValue = "true")
public class TenantNativeRpcConfiguration {
  @Bean
  @ConditionalOnMissingBean
  ReactorBillingServiceGrpc.ReactorBillingServiceStub tenantCatalogStub(ManagedDomainReads reads) {
    return ReactorBillingServiceGrpc.newReactorStub(reads.channel("billing-service"));
  }

  @Bean
  @ConditionalOnMissingBean
  ReactorBillingProvisioningServiceGrpc.ReactorBillingProvisioningServiceStub
      tenantBillingProvisioningStub(ManagedDomainReads reads) {
    return ReactorBillingProvisioningServiceGrpc.newReactorStub(reads.channel("billing-service"));
  }

  @Bean
  @ConditionalOnMissingBean
  ReactorWorkflowProvisioningServiceGrpc.ReactorWorkflowProvisioningServiceStub
      tenantWorkflowProvisioningStub(ManagedDomainReads reads) {
    return ReactorWorkflowProvisioningServiceGrpc.newReactorStub(reads.channel("workflow-service"));
  }
}
