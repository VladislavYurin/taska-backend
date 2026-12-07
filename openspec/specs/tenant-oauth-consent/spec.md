# tenant-oauth-consent Specification

## Purpose

Связать выбор одной компании в приложении с проверенным OAuth-согласием на сервере авторизации, сохранив явное решение пользователя и неизменяемые границы подключения.

## Requirements

### Requirement: Approval derives authority from a pending request
Система SHALL принимать REST approval только от текущей tenant web session. Client, account и scopes SHALL проверяться по действующему pending OAuth request до создания grant. Публичный payload SHALL содержать только tenantId и authorizationRequestId; Idempotency-Key обязателен.

#### Scenario: Matching account approval
- **WHEN** текущий аккаунт выбирает свою доступную компанию для действующего запроса с read
- **THEN** ответ201 содержит grantId, тот же tenantId и относительный /consent с исходным state и tenant_grant; права не превышают pending request

#### Scenario: Account mismatch or forged input
- **WHEN** аккаунт tenant session отличается от pending actor либо подменены client/scopes/tenant
- **THEN** несовпадение аккаунта получает403 ACCOUNT_MISMATCH, прочая подмена — контрактный отказ; approval/receipt и существующее подключение не изменяются

#### Scenario: Expired request and dependency outage
- **WHEN** pending request истёк/использован либо его владелец недоступен
- **THEN** система отказывает с INVALID_STATE либо503 DEPENDENCY_UNAVAILABLE и не создаёт grant

### Requirement: Retry cannot change the approved company
Система SHALL сохранять идемпотентный receipt допустимого повтора и единственность одобрения на аккаунт/authorization request. Повтор с другой компанией SHALL не заменять прежнее подключение.

#### Scenario: Retry and second company
- **WHEN** повторяется исходный ключ либо выполняется новое одобрение того же запроса на другую компанию
- **THEN** допустимый повтор возвращает прежний grant; другая компания получает409 INVALID_STATE без изменений

### Requirement: Tenant selection preserves explicit consent
При native OAuth система SHALL передавать пользователя без grant на настроенный HTTPS /connect с корректно закодированными state/client_id/scope. Возврат SHALL показывать согласие на AS origin и требовать явного Allow; доступ можно сузить. Просмотр SHALL не расходовать grant.

#### Scenario: Selection and return
- **WHEN** пользователь возвращается с действующим tenant_grant
- **THEN** карточка показывает компанию либо предусмотренную нейтральную подпись, а Allow передаёт grant и выбранные scopes с CSRF; token привязан только к одобренной компании

#### Scenario: Cancel choice
- **WHEN** приложение возвращает tenant_choice=cancelled
- **THEN** страница показывает Deny и Choose a company, не перенаправляет автоматически и не выдаёт grant/token

#### Scenario: Tampered grant and classic mode
- **WHEN** grant подменён/истёк либо native OAuth выключен
- **THEN** неверный native grant не выдаёт token; classic consent сохраняет прежний flow без tenant selection
