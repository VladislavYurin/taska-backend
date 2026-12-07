# Tasks

## 1. Проверенное одобрение

- [x] 1.1 Добавить private pending lookup и append-only digest index в oauth-server; проверить реальную БД, неверный service credential, истечение, использованный state, неизменность pending request; описать private contract.
- [x] 1.2 Проверять pending account/client/scopes в auth до grants.approve; добавить проверки ACCOUNT_MISMATCH без записи, retry/другой компании, недоступности и старых payload; обновить blueprint.
- [x] 1.3 Добавить non-consuming grant inspection в identity RPC; проверить account/client/state/expiry, отсутствие claimed_at до Allow и совместимость потребителей.

## 2. Публичный путь

- [x] 2.1 Опубликовать строгое REST approval с Idempotency-Key и текущей tenant session, статическим OpenAPI и HTTP-тестами успеха/отказа/details.code.
- [x] 2.2 Добавить настроенный connect_uri, native consent/cancel/return в consent.js/html; проверить кодирование, явный Allow, Deny, сужение scopes, неверный grant и classic flow; синхронизировать ADR и deployment-настройки без включения shared stage.

## 3. Сквозная проверка

- [x] 3.1 Выполнить применимые harness auth/oauth/gateway и общих контрактов, явные auth IT, docs/strict OpenSpec; сверить фактические counts без skips.
- [x] 3.2 Создать отдельный PR, разобрать CI и AI/manual review, повторить own HTTP/RPC/browser проверки после финальных правок, подтвердить cleanup и описать внешние ограничения.

## Workflow follow-up

- Синхронизировать спецификацию и архивировать завершённый change.
- Перед merge дождаться всех required CI на финальном head. После проверок слить в develop согласно поручению пользователя, обновить Jira и проверить deployment workflow.
