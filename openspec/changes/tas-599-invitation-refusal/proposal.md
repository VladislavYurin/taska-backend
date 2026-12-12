## Why

[TAS-599](https://jira.ozero.dev/browse/TAS-599) уточняет контракт [TAS-567](https://jira.ozero.dev/browse/TAS-567). На develop `3ac8b344` предпросмотр и приём показывают общий `TENANT_INACTIVE` для удаляемой компании. Выбор ошибки REQUIRED при нескольких отсутствующих полях зависит от порядка обхода множества в JVM.

## What Changes

- Возвращать `TENANT_DELETING` в существующих списках причин предпросмотра и отказа в приёме.
- Если пропущено несколько обязательных полей, стабильно выбирать первое из них по алфавиту.

## Capabilities

### New Capabilities

- `invitation-refusal-contract` — причина удаления компании и стабильный порядок проверки обязательных полей.

### Modified Capabilities

## Impact

Меняются tenant-service, Gateway и документация REST. Форма ответов, доступы, protobuf, миграции, клиентский код и настройка стенда остаются прежними.
