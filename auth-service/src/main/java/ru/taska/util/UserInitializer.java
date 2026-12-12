package ru.taska.util;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import ru.taska.domain.GlobalRole;
import ru.taska.entity.*;
import ru.taska.repository.CredentialRepository;
import ru.taska.repository.UserRepository;
import ru.taska.security.PasswordHashService;

/** Создание первого администратора выполняется в одной транзакции с его паролем. */
@Component
@Profile("!test")
public class UserInitializer implements ApplicationRunner {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(UserInitializer.class);
  static final String ADMIN_EMAIL = "admin@adminov.ru";
  static final String DEMO_EMAIL = "defaultuser@mail.ru";
  private final UserRepository users;
  private final CredentialRepository credentials;
  private final PasswordHashService passwords;
  private final TransactionalOperator transactions;
  private final String adminPassword;
  private final boolean demo;
  private final String demoPassword;

  public UserInitializer(
      UserRepository users,
      CredentialRepository credentials,
      PasswordHashService passwords,
      @Qualifier("transactionalOperator") TransactionalOperator transactions,
      @Value("${admin.password:}") String adminPassword,
      @Value("${taska.initializer.test-demo-enabled:false}") boolean demo,
      @Value("${taska.initializer.demo-password:}") String demoPassword) {
    this.users = users;
    this.credentials = credentials;
    this.passwords = passwords;
    this.transactions = transactions;
    this.adminPassword = adminPassword;
    this.demo = demo;
    this.demoPassword = demoPassword;
  }

  @Override
  public void run(ApplicationArguments args) {
    if (demo && (demoPassword.isBlank() || demoPassword.equals(adminPassword)))
      throw new IllegalStateException("A separate demo credential is required");
    // Every instance acquires the same transaction lock before checking the role.
    // The address of an existing administrator does not affect the lock key.
    var bootstrap =
        users
            .lockBootstrapEmail(ADMIN_EMAIL)
            .then(Mono.defer(() -> users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN)))
            .flatMap(
                present ->
                    present
                        ? Mono.empty()
                        : seed(ADMIN_EMAIL, "admin", GlobalRole.GLOBAL_ADMIN, adminPassword));
    if (demo)
      bootstrap =
          bootstrap.then(
              Mono.defer(
                  () ->
                      users
                          .lockBootstrapEmail(DEMO_EMAIL)
                          .then(seed(DEMO_EMAIL, "defaultUser", GlobalRole.USER, demoPassword))));
    transactions.transactional(bootstrap).block();
  }

  private Mono<Void> seed(String email, String displayName, GlobalRole role, String password) {
    return users
        .findByEmail(email)
        .hasElement()
        .flatMap(
            occupied -> {
              if (occupied) {
                if (role == GlobalRole.GLOBAL_ADMIN)
                  return Mono.error(new IllegalStateException("Bootstrap address already allocated"));
                LOG.info("Skipping demo initialization because an account already exists");
                return Mono.empty();
              }
              if (password.isBlank())
                return Mono.error(
                    new IllegalStateException("admin.password is required to create the first administrator"));
              return Mono.fromCallable(() -> passwords.encode(password, HashingAlgorithm.BCRYPT))
                  .subscribeOn(Schedulers.boundedElastic())
                  .flatMap(
                      hash ->
                          users
                              .save(
                                  User.builder()
                                      .globalRole(role)
                                      .email(email)
                                      .displayName(displayName)
                                      .status(UserStatus.ACTIVE)
                                      .build())
                              .flatMap(
                                  user ->
                                      credentials.save(
                                          Credential.builder()
                                              .userId(user.getId())
                                              .credentialType(CredentialType.PASSWORD)
                                              .secretHash(hash)
                                              .algo(HashingAlgorithm.BCRYPT)
                                              .failedAttempts(0)
                                              .build())))
                  .then();
            });
  }
}
