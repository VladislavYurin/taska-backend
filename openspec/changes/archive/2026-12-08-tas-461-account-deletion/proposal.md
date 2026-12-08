# Proposal

## Why

TAS-461 добавляет безопасное подтверждение удаления собственного глобального аккаунта. На реализованной базе develop `075071b4617c9b5f22cfcd363c621a624974e589` есть web-сессии, private delivery и смена email, но нет account offboarding и общего admission fence.

## What Changes

- Публичные web-only операции `getAccountDeletionPrerequisites`, `createAccountDeletionChallenge`, `deleteAccount` с текущей авторизацией и отдельным purpose DELETE_ACCOUNT.
- Проверка всех компаний и членств: сначала ownership, затем последний ACTIVE TENANT_ADMIN; полные counts и ограниченные образцы с именами, каналами и причинами отказа.
- Решение TAS-557: DELETING блокирует до DELETED; AUTO_CLOSED также блокирует; OWNER_CANCELLED и DELETED не блокируют. Чужие ограничения компаний не блокируют личную операцию.
- Одноразовый восьмизначный код на verified email или ранее привязанный глобальный Telegram, версия назначения, expiry, attempt/rate limits и закрытая доставка.
- Долговечный глобальный fence, повторная проверка и одна идемпотентная операция; 202 только после закрытия доступа. Безопасный повтор после неоднозначного ответа возвращает ту же операцию.
- Все writers членств/владения учитывают fence; конкурентные удаления и leave не лишают компанию последнего администратора.

## Capabilities

### New Capabilities

- `global-account-deletion`: предварительные условия, подтверждение, глобальное закрытие доступа и повтор операции.

### Modified Capabilities

- `notification-delivery`: source-bound DELETE_ACCOUNT по выбранному email/Telegram без fallback и без обычных preferences.
- `tenant-ownership-transfer`: запрет назначения владельцем аккаунта с закрытым admission.

## Impact

Auth, tenant, notification, gateway, общие protobuf/trust policies и добавочные миграции владельцев данных. Канонический REST и blueprint синхронизируются; проверки включают реальные PostgreSQL races и собственный локальный E2E.

Физическая очистка и массовое завершение членств TAS-494/496/520, финансовые архивы и операторский путь TAS-482, rollout TAS-553 и данные действующих компаний не входят в эту задачу. Закрытие доступа не означает физическое стирание; сроки D253 остаются обязанностью последующей очистки. Уже выданное разрешение пользователя включает реализацию и merge в develop; развёртывание будет проверяться отдельно от факта merge.
