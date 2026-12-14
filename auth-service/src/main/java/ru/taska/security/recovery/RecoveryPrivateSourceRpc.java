package ru.taska.security.recovery;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.grpc.server.service.GrpcService;
import reactor.core.publisher.Mono;
import ru.taska.api.b2b.v1.PreparePrivateDeliveryRequest;
import ru.taska.api.b2b.v1.PreparedPrivateDelivery;
import ru.taska.api.b2b.v1.PrivateDeliveryPurpose;
import ru.taska.api.b2b.v1.ReactorPrivateDeliverySourceServiceGrpc;
import ru.taska.security.session.AdminMfaDeliverySource;
import ru.taska.security.tenant.RpcContextBridge;

@GrpcService
@ConditionalOnProperty(name = "taska.b2b.sessions.enabled", havingValue = "true")
public class RecoveryPrivateSourceRpc
    extends ReactorPrivateDeliverySourceServiceGrpc.PrivateDeliverySourceServiceImplBase {
  private final PasswordRecoveryStore store;
  private final ru.taska.security.account.EmailChangeStore email;

  private final ru.taska.security.account.AccountDeletionStore deletion;
  private final AdminMfaDeliverySource adminMfa;

  @org.springframework.beans.factory.annotation.Autowired
  public RecoveryPrivateSourceRpc(
      PasswordRecoveryStore store,
      ru.taska.security.account.EmailChangeStore email,
      ru.taska.security.account.AccountDeletionStore deletion,
      AdminMfaDeliverySource adminMfa) {
    this.store = store;
    this.email = email;
    this.deletion = deletion;
    this.adminMfa = adminMfa;
  }

  public RecoveryPrivateSourceRpc(PasswordRecoveryStore store) {
    this(store, null, null, null);
  }

  public RecoveryPrivateSourceRpc(
      PasswordRecoveryStore store, ru.taska.security.account.EmailChangeStore email) {
    this(store, email, null, null);
  }

  @org.springframework.beans.factory.annotation.Autowired
  private ru.taska.security.account.TenantConfirmationRpc tenantDeletion;

  @org.springframework.beans.factory.annotation.Autowired
  private ru.taska.security.account.SignupMail signup;

  private Mono<PreparedPrivateDelivery> prepareSource(PreparePrivateDeliveryRequest q) {
    if (signup != null && q.getPurpose() == PrivateDeliveryPurpose.ACCOUNT_CONFIRMATION)
      return signup.prepare(q);
    if(tenantDeletion!=null && q.getPurpose()==PrivateDeliveryPurpose.DELETE_TENANT)
      return tenantDeletion.prepare(q);
    if (adminMfa != null && q.getPurpose() == PrivateDeliveryPurpose.ADMIN_LOGIN)
      return adminMfa.prepare(q);
    if (deletion != null && q.getPurpose() == PrivateDeliveryPurpose.DELETE_ACCOUNT)
      return deletion.prepare(q);
    return email != null
            && (q.getPurpose() == PrivateDeliveryPurpose.ADMIN_EMAIL_ENROLLMENT
                || q.getPurpose() == PrivateDeliveryPurpose.CHANGE_EMAIL
                || q.getPurpose() == PrivateDeliveryPurpose.EMAIL_CHANGE_SECURITY)
        ? email.prepare(q)
        : store.prepare(q);
  }

  @Override
  public Mono<PreparedPrivateDelivery> prepare(Mono<PreparePrivateDeliveryRequest> input) {
    return RecoveryAuthority.errors(
        RpcContextBridge.inbound(
            input.flatMap(
                q ->
                    RecoveryAuthority.service(
                            "notification-service",
                            "NOTIFICATION_DELIVERY",
                            "preparePrivateNotificationDelivery",
                            "notifications:prepare")
                        .then(Mono.defer(() -> prepareSource(q))))));
  }
}
