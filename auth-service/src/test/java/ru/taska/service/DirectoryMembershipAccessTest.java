package ru.taska.service;

import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import ru.taska.api.b2b.v1.MembershipSnapshot;
import ru.taska.api.b2b.v1.MembershipValidation;
import ru.taska.api.b2b.v1.MembershipValidationBatch;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import ru.taska.entity.User;
import ru.taska.exception.DomainException;
import ru.taska.exception.DomainStatus;
import ru.taska.security.trust.GrpcMembershipAuthority;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static ru.taska.util.DirectoryFixturesTest.ACTOR;
import static ru.taska.util.DirectoryFixturesTest.TENANT_A;
import static ru.taska.util.DirectoryFixturesTest.assertDomain;
import static ru.taska.util.DirectoryFixturesTest.id;

/**
 * Проверяет допуск пользователя к справочнику на основании membership authority.
 *
 * <p>Покрывает успешное подтверждение, отсутствие участия, неактивное участие,
 * недоступность зависимости и повторную проверку после отзыва membership.
 * Реальный RPC и правила определения ACTIVE проверяются отдельно.
 */
@Timeout(10)
@DisplayName("DirectoryMembershipAccess: доступ только при подтверждённом текущем membership")
class DirectoryMembershipAccessTest {

    private GrpcMembershipAuthority authority;
    private DirectoryMembershipAccess service;
    private User actor;

    @Test
    void membershipPresenceMustExactlyMatchFoundEvenForExplicitEmptyMessages() {
        var tenant = TENANT_A.toString();
        var expected = List.of(ACTOR);
        var absent = MembershipValidation.newBuilder().setUserId(ACTOR.toString()).setFound(false).build();
        var snapshot = MembershipSnapshot.newBuilder().setTenantId(tenant)
                .setUserId(ACTOR.toString()).setTenantMembershipVersion("1").build();
        var present = absent.toBuilder().setFound(true).setMembership(snapshot).build();
        var batch = MembershipValidationBatch.newBuilder().setTenantId(tenant)
                .setTenantMembershipVersion("1").addItems(absent);
        for (var item : List.of(absent, present)) {
            var valid = batch.setItems(0, item).build();
            assertSame(valid, DirectoryMembershipAccess.checkedBatch(tenant, expected, valid));
        }
        for (var item : List.of(absent.toBuilder().setMembership(snapshot).build(),
                absent.toBuilder().setMembership(MembershipSnapshot.getDefaultInstance()).build(),
                present.toBuilder().clearMembership().build(),
                present.toBuilder().setMembership(snapshot.toBuilder().clearTenantMembershipVersion()).build(),
                present.toBuilder().setMembership(snapshot.toBuilder().setTenantMembershipVersion("2")).build(),
                present.toBuilder().setMembership(MembershipSnapshot.getDefaultInstance()).build())) {
            var invalid = batch.setItems(0, item).build();
            var error = assertThrows(DomainException.class,
                    () -> DirectoryMembershipAccess.checkedBatch(tenant, expected, invalid));
            assertEquals(DomainStatus.UNAVAILABLE, error.getStatus());
        }
    }

    @BeforeEach
    void setUp() {
        authority = mock(GrpcMembershipAuthority.class);
        var beans = new StaticListableBeanFactory();
        beans.addBean("grpcMembershipAuthority", authority);
        service = new DirectoryMembershipAccess(beans.getBeanProvider(GrpcMembershipAuthority.class));
        actor = User.builder().id(ACTOR).build();
    }

    /**
     * Проверяет успешное завершение при получении поколения активного membership.
     * В authority должны передаваться UUID выбранной компании и самого актора.
     */
    @Test
    @DisplayName("Подтверждённое ACTIVE membership разрешает доступ к выбранной компании")
    void allowsConfirmedMembership() {
        when(authority.current(TENANT_A, ACTOR))
                .thenReturn(Mono.just(7L));

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .verifyComplete();

        verify(authority).current(TENANT_A, ACTOR);
        verifyNoMoreInteractions(authority);
    }

    @Test
    void selectedCurrentAdministratorUsesTargetAuthorityWithoutMembership() {
        actor.setGlobalRole(ru.taska.domain.GlobalRole.GLOBAL_ADMIN);
        var session = java.util.UUID.randomUUID().toString();
        var claims = ru.taska.api.b2b.v1.TrustedTenantContext.newBuilder()
                .setActorUserId(ACTOR.toString()).setTenantId(TENANT_A.toString())
                .setCredentialKind(ru.taska.api.b2b.v1.CredentialKind.CREDENTIAL_KIND_WEB_TENANT)
                .setSessionId(session).setCredentialId(session).addScopes("read")
                .setAdministrativeScope(ru.taska.api.b2b.v1.AdminScope.newBuilder()
                        .setKind(ru.taska.api.b2b.v1.AdminScope.KindValue.KIND_TENANT_SET)
                        .addTenantIds(TENANT_A.toString()))
                .setAdministrativeLevel(ru.taska.api.b2b.v1.AdminGrant.LevelValue.LEVEL_MODIFY).build();
        when(authority.administrativeTarget(TENANT_A, ACTOR)).thenReturn(Mono.empty());
        StepVerifier.create(ru.taska.security.tenant.DirectoryContextFixture.withClaims(claims,
                service.check(actor,TENANT_A.toString()))).verifyComplete();
        verify(authority).administrativeTarget(TENANT_A, ACTOR);
        // A primary GA role by itself keeps the ordinary membership requirement.
        when(authority.current(TENANT_A, ACTOR)).thenReturn(Mono.empty());
        StepVerifier.create(service.check(actor,TENANT_A.toString()))
                .expectError(DomainException.class).verify();
    }

    /**
     * Проверяет отказ при отсутствии membership у актора.
     * Пустой ответ authority должен стать PERMISSION_DENIED с понятной причиной.
     */
    @Test
    @DisplayName("Отсутствующее membership возвращает TENANT_MEMBERSHIP_REQUIRED")
    void deniesMissingMembership() {
        when(authority.current(TENANT_A, ACTOR))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .expectErrorSatisfies(error -> {
                    assertDomain(error, DomainStatus.PERMISSION_DENIED);
                    assertEquals(
                            "TENANT_MEMBERSHIP_REQUIRED",
                            ((DomainException) error).getDetails().get("reason")
                    );
                })
                .verify();
    }

    /**
     * Проверяет сохранение отказа authority для неактивного membership.
     * Метод не должен превращать такую ошибку в успешный Mono<Void>.
     */
    @Test
    @DisplayName("Неактивное membership не допускает пользователя к справочнику")
    void propagatesInactiveMembership() {
        var failure = new DomainException(
                DomainStatus.PERMISSION_DENIED,
                "MEMBERSHIP_INACTIVE"
        );
        when(authority.current(TENANT_A, ACTOR))
                .thenReturn(Mono.error(failure));

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .expectErrorSatisfies(error -> assertSame(failure, error))
                .verify();
    }

    /**
     * Проверяет закрытый отказ при недоступности сервиса membership.
     * Ошибка зависимости не должна трактоваться как наличие членства.
     */
    @Test
    @DisplayName("Недоступность authority прекращает проверку и не разрешает доступ")
    void propagatesAuthorityFailure() {
        var failure = new DomainException(
                DomainStatus.UNAVAILABLE,
                "Membership authority unavailable"
        );
        when(authority.current(TENANT_A, ACTOR))
                .thenReturn(Mono.error(failure));

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .expectErrorSatisfies(error -> assertSame(failure, error))
                .verify();
    }

    /**
     * Проверяет сценарий TAS-321: успешный первый запрос не сохраняет разрешение
     * для следующих запросов после отзыва membership.
     */
    @Test
    @DisplayName("Отзыв membership между запросами немедленно прекращает directory-доступ")
    void rechecksMembershipAfterRevocation() {
        when(authority.current(TENANT_A, ACTOR))
                .thenReturn(Mono.just(1L), Mono.empty());

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .verifyComplete();

        StepVerifier.create(service.check(actor, TENANT_A.toString()))
                .expectErrorSatisfies(
                        error -> assertDomain(error, DomainStatus.PERMISSION_DENIED)
                )
                .verify();

        verify(authority, times(2)).current(TENANT_A, ACTOR);
    }
}
