# Proposal

## Why

[TAS-551](https://jira.ozero.dev/browse/TAS-551): на текущем develop classic POST comments заканчивается HTTP 500, потому что tenant outbox требует VerifiedTenantContext. Запрос уже успевает начать доменную транзакцию; поддерживаемой classic-публикации tenant events нет.

## What Changes

- Добавление, изменение и удаление комментария через legacy RPC без проверенного tenant-контекста получают явный FAILED_PRECONDITION / HTTP 400 с details.code=TENANT_REQUIRED до вызова доменной записи.
- Проверка входных полей сохраняется; чтение classic-комментариев и native mutation сохраняют свои правила.
- Регрессия доказывает неизменность комментариев, history, watchers и outbox при отказе; native E2E подтверждает успешную запись.
- Это предусмотренный критериями задачи явный отказ несовместимого runtime, а не восстановление полноценной classic-записи. Tenant не синтезируется; outbox, ACL и RLS не ослабляются.

## Capabilities

### New Capabilities

Нет.

### Modified Capabilities

- `tenant-issue-subresources`: ранний явный отказ comment mutation при несовместимом classic runtime.

## Impact

Issue-service legacy comment RPC, его тесты, локальный owned E2E и описание REST-ответа. Native tenant adapters, proto, миграции и данные общего стенда не изменяются. Реализация и merge входят в поручение пользователя; фактическое развёртывание проверяется отдельно.
