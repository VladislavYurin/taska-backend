# Proposal

## Why

TAS-560 исправляет несовпадения публичных account security контрактов после develop `270ac16d`: клиент не различает причины отказов, готовность удаления и состояние повторной отправки. Реализация TAS-479/TAS-461 уже merged; новое поведение ещё не реализовано и не развёрнуто.

## What Changes

- Остаток resend, точный cooldown и отдельный RESEND_LIMIT без Retry-After.
- Машинные причины REQUIRED/FORMAT/MISMATCH/REAUTH_REQUIRED и понятные английские violations; отдельный 403 REAUTHENTICATION_REQUIRED для устаревшей сессии аккаунта без пароля.
- Нелокализованное представление Telegram, реальная policyReady и POLICY_NOT_CONFIGURED до эффектов; outcome на всех 503 удаления.
- ACCOUNT_DELETING, безопасный повтор принятого удаления и корректные resolutions создания компании.
- Исправленные REST/blueprint контракты и локальные регрессии.

## Capabilities

### New Capabilities

Нет.

### Modified Capabilities

- `account-email-change`: причины reauth и доступный остаток повторной отправки.
- `global-account-deletion`: policy readiness, outcome, безопасный повтор, каналы и resolutions.

## Impact

Auth, gateway, notification, tenant, additive proto, новая tenant миграция без изменения применённых changesets. Gateway error mapper затрагивает все Problem маршруты. Внешние провайдеры, физическая очистка и переключение общего стенда в trusted mode не входят в задачу; UI получает исправленный контракт через TAS-559.
