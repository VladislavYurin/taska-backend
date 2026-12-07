## Why
После закрытия TAS-321 и TAS-343 нативные поиск и доска должны возвращать только разрешённые задачи компании. SQL-ядро прежнего PR #330 не активировало публичный контракт.

## What Changes
- Фильтровать tenant/project ACL до count, group, pagination и window.
- Подключить нативные RPC поиска и доски, сохранив фильтры, курсоры и категории workflow.
- Обогащать только разрешённые результаты, не раскрывая удалённых авторов.
- Проверить PostgreSQL/RLS, реальные RPC и REST на собственных A/B-фикстурах.

## Capabilities
### New Capabilities
- `tenant-issue-queries`: поиск, доска и агрегаты в разрешённой области.
### Modified Capabilities
Нет.

## Impact
issue-service, project/workflow/auth RPC, gateway; добавочная миграция индексов. Общий стенд и rollout не входят в задачу.
