# global-password-recovery Specification

## Purpose

Восстанавливать пароль глобальной identity по ограниченному одноразовому recovery proof, сохраняя изоляцию аккаунтов, текущие memberships и обязательный MFA, с безопасной доставкой и повторяемым результатом.

## Requirements

### Requirement: Public recovery start conceals account existence
Public complete SHALL применять отдельный IP rate limit, включая invalid proofs/replay; IP SHALL определяться trusted gateway с учётом trusted proxy hops, без поля публичного JSON. requestPasswordRecovery SHALL возвращать одинаковые 202 acknowledgement для неизвестного, заблокированного и допустимого email. IP/email rate limits SHALL учитывать неизвестные адреса и не раскрывать account existence; sender address SHALL браться у владельца identity, без tenant зависимости.

#### Scenario: Anonymous request and rate limiting
- **WHEN** одинаковые публичные запросы относятся к известному/неизвестному/заблокированному адресу либо повторяются до лимита
- **THEN** acknowledgement не содержит user/token/delivery ID и не раскрывает состояние аккаунта; IP rate limit и email suppression применяются независимо от наличия identity

### Requirement: Recovery proof is purpose bound single use and expiring
Система SHALL хранить только hash token, purpose, account/contact versions и expiry. Invitation/MFA/foreign/expired/used proof SHALL давать одинаковый CONFIRMATION_EXPIRED без изменения credentials; concurrent consume SHALL выполнять один reset.

#### Scenario: Invalid proof and competing requests
- **WHEN** поступает invite token, просроченный/reused token либо параллельно завершаются две разные операции с одним recovery token
- **THEN** чужой purpose не принимается; одна операция меняет пароль, остальные не создают частичный эффект, повторную сессию или security event

### Requirement: Successful reset revokes identity sessions atomically
Правильный proof SHALL атомарно установить PASSWORD credential, отозвать web/tenant/refresh/recovery grants identity и сохранить receipt/security notice. Memberships, роли, profile_version и другие identity SHALL сохраняться; reset SHALL NOT выдавать сессию или обходить GLOBAL_ADMIN MFA.

#### Scenario: Account participates in two companies
- **WHEN** пользователь с сессиями A/B, включая временный login lock, успешно завершает recovery
- **THEN** новый пароль задан, прежние сессии/refresh не действуют, lock PASSWORD снят; memberships/роли A/B и другого пользователя не меняются; GLOBAL_ADMIN продолжает требовать email MFA при новом входе

#### Scenario: Password authentication races with reset
- **WHEN** PASSWORD login или refresh начат до reset и завершается после его commit
- **THEN** старый password proof не создаёт session нового поколения, старый refresh не восстанавливается и устаревший Credential не перезаписывает новый hash

### Requirement: Lost response replay preserves the completed result
В пределах receipt TTL одинаковые token/key/body SHALL возвращать прежний 204 после consume без повторного reset, даже если исходный ответ потерян. Другое тело с тем же token/key SHALL давать IDEMPOTENCY_CONFLICT; consumed proof SHALL NOT разрешать новую операцию.

#### Scenario: Response lost after commit
- **WHEN** клиент повторяет complete с тем же key/body либо с другим новым паролем под тем же key
- **THEN** первый повтор даёт 204 с неизменными версиями/credentials/outbox; изменённое тело даёт 409, другой key с потраченным proof даёт единый 422

### Requirement: Private recovery delivery exposes no secrets
Auth SHALL передавать delivery только opaque handle, исходные event/identity/purpose и TTL. Private Prepare SHALL проверять актуальный аккаунт/contact/version/consume и возвращать ссылку /reset-password?token=... только по текущему защищённому service RPC. Tokens/passwords/SMTP body SHALL отсутствовать в SQL outbox, logs, audit и public response.

#### Scenario: Delivery retry and changed source
- **WHEN** ordinary flags выключены, transport временно недоступен либо account/contact/token отозван до dequeue
- **THEN** recovery/security используют отдельный purpose и durable retry без duplicate event; stale source не отправляется, ссылка не перенаправляется на новый контакт, raw secret не сохраняется в очереди и не попадает в отчёт

### Requirement: Password selection and own credential state stay consistent
Recovery SHALL применять тот же PasswordValidator, что действующие password flows, и устанавливать первый пароль provider-only identity. Собственное чтение SHALL предоставлять passwordSet по актуальному PASSWORD credential; directory/другой actor SHALL NOT получать credential state или право менять чужой пароль.

#### Scenario: Provider account and another tenant administrator
- **WHEN** provider-only account читает свой password state и выполняет recovery либо TENANT_ADMIN пытается выбрать чужую identity без её proof
- **THEN** собственный marker меняется false→true после reset; пароль проходит общую политику, другой actor не получает секрет/credential state и не меняет чужие credentials
