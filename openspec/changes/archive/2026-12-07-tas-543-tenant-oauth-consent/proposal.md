## Why

TAS-543: режим компаний требует tenant_grant на согласии OAuth, но страница не передаёт пользователя в приложение и gateway не публикует approve. Существующий RPC доверяет client/scopes из payload до проверки pending authorization: несовпадение аккаунта обнаруживается после расходования одобрения.

## What Changes

- POST /api/v1/auth/tenant-oauth-consents с tenant web session и Idempotency-Key принимает только tenantId и authorizationRequestId.
- Auth проверяет ожидающий OAuth-запрос через защищённое соединение до записи grant; client/scopes берутся у владельца, несовпадение аккаунта возвращает ACCOUNT_MISMATCH без изменений.
- Страница oauth-server передаёт в настроенный HTTPS /connect, возвращается с tenant_grant и сохраняет явное Allow, сужение scopes, Deny и сценарий отмены. Просмотр не расходует grant.
- Контракты и ADR описывают границу origin и совместное включение флагов; classic режим сохраняется.

## Capabilities

### New Capabilities
- `tenant-oauth-consent`: проверенное одобрение подключения к одной компании и переход между приложением и сервером авторизации.

### Modified Capabilities
Нет.

## Impact

Gateway REST/static OpenAPI, auth grant authority/identity RPC, oauth-server pending storage/consent assets, blueprint и ADR TAS-400. Append-only миграция pending-state digest и additive internal proto. UI /connect принадлежит TAS-544; внешние provider keys и shared native activation сюда не входят. Базовый develop915ddad6; перед публикацией ветка обновится после TAS-536. Локальные проверки не означают, что native claude.ai включён на общем стенде.
