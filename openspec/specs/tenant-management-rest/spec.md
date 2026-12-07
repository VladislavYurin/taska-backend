# Tenant Management REST Specification

## Purpose

Дать клиентам публичный доступ к готовым операциям управления компаниями и их сессиями с действующими полномочиями, совместимыми данными и проверяемыми отказами.

## Requirements

### Requirement: Ready operations are reachable through REST
Система SHALL публиковать 15 согласованных операций TAS-536 в authoritative OpenAPI и выполнять соответствующие готовые бизнес-команды. Вход, приглашения и восстановление пароля SHALL оставаться явно обозначенными отдельными задачами TAS-328/335/336/339/327.

#### Scenario: Ready operation invocation
- **WHEN** клиент вызывает create/revoke tenant session, refresh, create/cancel tenant, tenant operation, member list/role/state/remove/leave, tenant/project quota либо billing plans/entitlement
- **THEN** маршрут существует и возвращает предусмотренный контрактом результат или проверенный отказ, а не отсутствие обработчика

#### Scenario: Public refresh and plans
- **WHEN** клиент передаёт действующий refresh credential без access token либо запрашивает опубликованные тарифы
- **THEN** операция выполняется по своему публичному контракту; private tenant/account данные каталогу не добавляются

### Requirement: Current authority and safe errors survive the REST boundary
Система SHALL проверять текущие credential, actor и tenant/project scope у владельца, передавать стабильный details.code и сохранять данные при отказе. TenantId из URL SHALL не давать полномочий; глобальная роль без требуемого MFA/grant SHALL не разрешать административный обход.

#### Scenario: Foreign tenant or project
- **WHEN** actor подставляет чужой tenant/project, недостаточный scope или отозванное членство
- **THEN** запрос получает контрактный отказ без чужих данных и без изменения состояния

#### Scenario: Credential denial code
- **WHEN** первичная проверка сообщает MEMBERSHIP_INACTIVE, TENANT_MISMATCH, MFA_REQUIRED, TOKEN_REVOKED или ADMIN_GRANT_REQUIRED
- **THEN** REST сохраняет этот машинный код в details.code, не требуя разбора message

### Requirement: Mutations preserve receipts and versions
Система SHALL передавать исходный Idempotency-Key и текущую версию If-Match, соблюдать бизнес-проверки подтверждения и возвращать существующий результат допустимого повтора. Ответы Tenant SHALL сохранять creationOperationId, creationKind и planVersionId при их наличии.

#### Scenario: Repeat and version conflict
- **WHEN** повторена принятая команда с тем же ключом либо передана устаревшая версия
- **THEN** повтор возвращает предусмотренный receipt, конфликт не меняет membership/tenant/quota; gateway не создаёт новый ключ

#### Scenario: Tenant creation projection
- **WHEN** компания создаётся или читается через list/get/команду
- **THEN** клиент получает доступные поля создания и может прочитать соответствующую операцию

### Requirement: Shared operation URL preserves owner boundaries
Система SHALL обслуживать операции компании и PROJECT_DELETE на одном существующем URL с сохранением их authority. WEB_GLOBAL SHALL читать только разрешённую собственную операцию создания без приобретения tenant authority; административное чтение удаления проекта SHALL сохранять действующую проверку admin target.

#### Scenario: Both operation owners
- **WHEN** разрешённый actor читает собственную tenant operation либо доступную PROJECT_DELETE
- **THEN** возвращается операция правильного владельца с прежними полями, без изменения её состояния

#### Scenario: Failed owner lookup
- **WHEN** владелец операции недоступен либо отказал в доступе
- **THEN** ошибка не превращается в успех или доступ к чужому ресурсу; только отсутствие операции допускает проверку другого владельца
