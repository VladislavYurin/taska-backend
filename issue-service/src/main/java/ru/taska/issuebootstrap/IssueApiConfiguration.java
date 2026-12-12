package ru.taska.issuebootstrap;

import io.r2dbc.spi.ConnectionFactory;
import java.time.Clock;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import ru.taska.capability.ManagedDomainReads;
import ru.taska.capability.TenantDecisionFacts;
import ru.taska.issuestorage.PrimaryIssueAccess;
import ru.taska.issuestorage.TenantIssueAccess;
import ru.taska.issuestorage.TenantIssueApi;
import ru.taska.issuestorage.TenantIssueGrpc;
import ru.taska.issuestorage.TenantIssueStore;
import ru.taska.r2dbc.TenantTransactionExecutor;
import ru.taska.security.tenant.RpcContextSecurity;
import ru.taska.security.tenant.RpcTrustBackend;

@Configuration(proxyBeanMethods = false)
@Profile("tenant-storage")
@ConditionalOnExpression(
    "${taska.rpc.context.enabled:false} && '${taska.rpc.trust.snapshot:}' != ''")
@Import({
  ru.taska.issuestorage.IssueTenantCleanup.class,
  ru.taska.issuestorage.IssueExportGrpc.class,
  TenantIssueGrpc.class,
  ru.taska.issuestorage.TenantAttachmentGrpc.class,
  ru.taska.issuestorage.AttachmentAdmissionGrpc.class,
  ru.taska.issuestorage.IssueProjectCleanup.class,
  ru.taska.issuestorage.AccountAssignmentCleanup.class,
  ru.taska.issuestorage.TenantTypeMigrationGrpc.class
})
public class IssueApiConfiguration {
  @Bean
  ru.taska.issuestorage.TenantTypeMigrationStore tenantTypeMigrationStore(
      ConnectionFactory factory, tools.jackson.databind.ObjectMapper json) {
    return new ru.taska.issuestorage.TenantTypeMigrationStore(
        new TenantTransactionExecutor(factory), json, Clock.systemUTC());
  }

  @Bean
  ru.taska.issuestorage.TenantTypeMigrationApi tenantTypeMigrationApi(
      ru.taska.issuestorage.TenantTypeMigrationStore store,
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security) {
    return new ru.taska.issuestorage.TenantTypeMigrationApi(store, facts, reads, security);
  }

  @Bean
  TenantDecisionFacts issueDecisionFacts(
      ConnectionFactory factory, ManagedDomainReads reads, RpcTrustBackend identity) {
    return new TenantDecisionFacts(
        new TenantTransactionExecutor(factory),
        reads,
        identity,
        Map.ofEntries(
            Map.entry(
                "getProjectTaskQuota",
                storageBinding(
                    ru.taska.api.b2b.v1.ProjectQuotaReadServiceGrpc.getGetProjectTaskQuotaMethod()
                        .getFullMethodName())),
            Map.entry(
                "storageQuotaInspect",
                storageBinding(
                    ru.taska.api.b2b.v1.StorageQuotaOwnerServiceGrpc.getInspectMethod()
                        .getFullMethodName())),
            Map.entry(
                "storageQuotaActivate",
                storageBinding(
                    ru.taska.api.b2b.v1.StorageQuotaOwnerServiceGrpc.getActivateMethod()
                        .getFullMethodName())),
            Map.entry(
                "storageQuotaCancel",
                storageBinding(
                    ru.taska.api.b2b.v1.StorageQuotaOwnerServiceGrpc.getCancelMethod()
                        .getFullMethodName())),
            Map.entry(
                "storageQuotaManifests",
                storageBinding(
                    ru.taska.api.b2b.v1.StorageQuotaOwnerServiceGrpc.getManifestsMethod()
                        .getFullMethodName()))),
        Clock.systemUTC());
  }

  private static TenantDecisionFacts.Binding storageBinding(String rpc) {
    return new TenantDecisionFacts.Binding(rpc, new RpcContextSecurity.Policy(true, false));
  }

  @Bean
  ru.taska.issuestorage.IssueQuotaGuard issueQuotaGuard(
      ConnectionFactory factory, ManagedDomainReads reads) {
    return new ru.taska.issuestorage.IssueQuotaGuard(new TenantTransactionExecutor(factory), reads);
  }

  @Bean
  PrimaryIssueAccess primaryIssueAccess(
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security,
      ru.taska.config.props.IssueProperties properties,
      ru.taska.issuestorage.IssueQuotaGuard quotas) {
    return new PrimaryIssueAccess(
        facts,
        reads,
        security,
        properties.allowedRoles().manageWorklogRoles().stream()
            .map(Enum::name)
            .collect(java.util.stream.Collectors.toSet()),
        quotas);
  }

  @Bean
  ru.taska.issuestorage.AttachmentUploadStore attachmentUploadStore(
      ConnectionFactory factory, ru.taska.storage.config.StorageProperties properties) {
    return new ru.taska.issuestorage.AttachmentUploadStore(
        new TenantTransactionExecutor(factory),
        Clock.systemUTC(),
        java.util.Set.copyOf(properties.getAllowedContentTypes()));
  }

  @Bean
  ru.taska.issuestorage.AttachmentUploadPolicy attachmentUploadPolicy(
      TenantDecisionFacts facts,
      ManagedDomainReads reads,
      RpcContextSecurity security,
      TenantIssueStore issues,
      ru.taska.issuestorage.AttachmentLifecyclePolicy lifecycle,
      ru.taska.issuestorage.IssueQuotaGuard quotas) {
    return new ru.taska.issuestorage.PrimaryAttachmentPolicy(
        facts, reads, security, issues, lifecycle, quotas);
  }

  @Bean
  ru.taska.issuestorage.AttachmentLifecycleStore attachmentLifecycleStore(
      ConnectionFactory factory) {
    return new ru.taska.issuestorage.AttachmentLifecycleStore(
        new TenantTransactionExecutor(factory));
  }

  @Bean
  ru.taska.issuestorage.AttachmentLifecyclePolicy attachmentLifecyclePolicy(
      ru.taska.issuestorage.AttachmentLifecycleStore store,
      TenantIssueStore issues,
      TenantIssueAccess access) {
    return new ru.taska.issuestorage.AttachmentLifecyclePolicy(store, issues, access);
  }

  @Bean
  ru.taska.issuestorage.AttachmentDeletions attachmentDeletions(
      ru.taska.issuestorage.AttachmentLifecycleStore store,
      ru.taska.issuestorage.StorageQuotaOwner owner,
      ru.taska.quota.StorageQuotaProtocol.Authority root) {
    return new ru.taska.issuestorage.AttachmentDeletions(store, owner, root);
  }

  @Bean
  ru.taska.storage.versioned.AttachmentContentObjects attachmentContentObjects(
      software.amazon.awssdk.services.s3.S3AsyncClient s3,
      ru.taska.storage.config.StorageProperties properties) {
    return new ru.taska.storage.versioned.S3AttachmentContentObjects(s3, properties.getBucket());
  }

  @Bean
  ru.taska.issuestorage.AttachmentLifecycle attachmentLifecycle(
      ru.taska.issuestorage.AttachmentLifecycleStore store,
      ru.taska.issuestorage.AttachmentLifecyclePolicy policy,
      ru.taska.storage.versioned.AttachmentContentObjects objects) {
    return new ru.taska.issuestorage.AttachmentLifecycle(store, policy, objects);
  }

  @Bean
  ru.taska.storage.versioned.UploadObjects attachmentUploadObjects(
      software.amazon.awssdk.services.s3.S3AsyncClient s3,
      software.amazon.awssdk.services.s3.presigner.S3Presigner signer,
      ru.taska.storage.versioned.VersionedObjects objects,
      ru.taska.storage.config.StorageProperties properties) {
    return new ru.taska.storage.versioned.S3UploadObjects(
        s3, signer, objects, properties.getBucket(), Clock.systemUTC());
  }

  @Bean
  ru.taska.issuestorage.AttachmentUploads attachmentUploads(
      ru.taska.issuestorage.AttachmentUploadStore store,
      ru.taska.issuestorage.StorageQuotaOwner owner,
      ru.taska.quota.StorageQuotaProtocol.Authority authority,
      ru.taska.storage.versioned.UploadObjects objects,
      ru.taska.issuestorage.AttachmentUploadPolicy policy) {
    return new ru.taska.issuestorage.AttachmentUploads(
        store, owner, authority, objects, policy, Clock.systemUTC());
  }

  @Bean
  ru.taska.issuestorage.TenantIssueQueries tenantIssueQueries(
      TenantIssueStore store, TenantIssueAccess access) {
    return new ru.taska.issuestorage.TenantIssueQueries(store, access);
  }

  @Bean
  ru.taska.issuestorage.TenantIssueQueryApi tenantIssueQueryApi(
      ru.taska.issuestorage.TenantIssueQueries queries,
      TenantIssueAccess access,
      ru.taska.issuestorage.TenantIssueMetadataApi metadata,
      ru.taska.config.props.IssueProperties properties) {
    return new ru.taska.issuestorage.TenantIssueQueryApi(queries, access, metadata, properties);
  }

  @Bean
  TenantIssueApi tenantIssueApi(
      TenantIssueStore store, TenantIssueAccess access, ManagedDomainReads reads) {
    return new TenantIssueApi(store, access, new ru.taska.issuestorage.IssueAuthorClient(reads));
  }

  @Bean
  ru.taska.issuestorage.TenantIssueLinkStore tenantIssueLinkStore(
      ConnectionFactory factory, tools.jackson.databind.ObjectMapper json) {
    return new ru.taska.issuestorage.TenantIssueLinkStore(
        new TenantTransactionExecutor(factory), json, Clock.systemUTC());
  }

  @Bean
  ru.taska.issuestorage.TenantIssueLinkApi tenantIssueLinkApi(
      ru.taska.issuestorage.TenantIssueLinkStore store, TenantIssueAccess access) {
    return new ru.taska.issuestorage.TenantIssueLinkApi(store, access);
  }
}
