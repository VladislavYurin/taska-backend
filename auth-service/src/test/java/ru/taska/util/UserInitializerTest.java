package ru.taska.util;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static ru.taska.util.UserInitializer.*;

import java.util.UUID;
import org.junit.jupiter.api.*;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import ru.taska.domain.GlobalRole;
import ru.taska.entity.*;
import ru.taska.repository.*;
import ru.taska.security.PasswordHashService;

class UserInitializerTest {
  UserRepository users = mock(UserRepository.class);
  CredentialRepository credentials = mock(CredentialRepository.class);
  PasswordHashService passwords = mock(PasswordHashService.class);
  TransactionalOperator tx = mock(TransactionalOperator.class);

  @BeforeEach
  void setup() {
    when(users.lockBootstrapEmail(any())).thenReturn(Mono.just(true));
    when(tx.transactional(any(Mono.class))).thenAnswer(i -> i.getArgument(0));
    when(users.findByEmail(anyString())).thenReturn(Mono.empty());
    when(users.save(any()))
        .thenAnswer(
            i -> Mono.just(i.<User>getArgument(0).toBuilder().id(UUID.randomUUID()).build()));
    when(passwords.encode(any(), eq(HashingAlgorithm.BCRYPT))).thenReturn("owned-hash");
    when(credentials.save(any())).thenAnswer(i -> Mono.just(i.getArgument(0)));
  }

  @Test
  void existingAdminAtAnyAddressIsPreservedAndDemoIsOff() {
    when(users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN)).thenReturn(Mono.just(true));
    new UserInitializer(users, credentials, passwords, tx, "", false, "").run(null);
    verify(users, never()).findByEmail(any());
    verify(users, never()).save(any());
    verifyNoInteractions(credentials, passwords);
  }

  @Test
  void bootstrapAndRepeatAreIdempotent() {
    when(users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN))
        .thenReturn(Mono.just(false), Mono.just(true));
    var seed = new UserInitializer(users, credentials, passwords, tx, "operator input", false, "");
    seed.run(null);
    seed.run(null);
    verify(users)
        .save(
            argThat(
                u ->
                    u.getGlobalRole() == GlobalRole.GLOBAL_ADMIN
                        && ADMIN_EMAIL.equals(u.getEmail())));
    verify(credentials)
        .save(argThat(c -> c.getUserId() != null && "owned-hash".equals(c.getSecretHash())));
    verify(users, never()).findByEmail(DEMO_EMAIL);
    verify(tx, times(2)).transactional(any(Mono.class));
  }

  @Test
  void missingInitialCredentialFailsOnlyWhenBootstrapIsNeeded() {
    when(users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN)).thenReturn(Mono.just(false));
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> new UserInitializer(users, credentials, passwords, tx, "", false, "").run(null));
    assertEquals("admin.password is required to create the first administrator", failure.getMessage());
    var order = inOrder(users);
    order.verify(users).lockBootstrapEmail(ADMIN_EMAIL);
    order.verify(users).existsByGlobalRole(GlobalRole.GLOBAL_ADMIN);
    order.verify(users).findByEmail(ADMIN_EMAIL);
    verify(users, never()).save(any());
    verifyNoInteractions(credentials, passwords);
  }

  @Test
  void occupiedAdminAddressNeverPromotesAnOrdinaryUser() {
    when(users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN)).thenReturn(Mono.just(false));
    when(users.findByEmail(ADMIN_EMAIL))
        .thenReturn(Mono.just(User.builder().globalRole(GlobalRole.USER).build()));
    assertThrows(
        IllegalStateException.class,
        () -> new UserInitializer(users, credentials, passwords, tx, "owned", false, "").run(null));
    verify(users, never()).save(any());
    verifyNoInteractions(credentials, passwords);
  }

  @Test
  void explicitTestModeNeedsSeparateCredentialAndNeverRotatesIt() {
    when(users.existsByGlobalRole(GlobalRole.GLOBAL_ADMIN)).thenReturn(Mono.just(true));
    for (String invalid : new String[] {"", "same"}) {
      assertThrows(
          IllegalStateException.class,
          () ->
              new UserInitializer(users, credentials, passwords, tx, "same", true, invalid)
                  .run(null));
    }
    when(users.findByEmail(DEMO_EMAIL)).thenReturn(Mono.empty(), Mono.just(User.builder().build()));
    var seed =
        new UserInitializer(users, credentials, passwords, tx, "admin input", true, "owned input");
    seed.run(null);
    seed.run(null);
    verify(users)
        .save(
            argThat(u -> u.getGlobalRole() == GlobalRole.USER && DEMO_EMAIL.equals(u.getEmail())));
    verify(passwords).encode("owned input", HashingAlgorithm.BCRYPT);
    verify(credentials).save(any());
  }
}
