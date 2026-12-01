## Why
Нативный tenant-storage ещё не обслуживает комментарии и worklogs. Существующий gateway теряет projectId вложенного URL, а прежние доменные таблицы не являются tenant-хранилищем.

## What Changes
- Добавить owner-схемы comments/worklogs, composite FK, RLS и атомарные receipts/history/outbox.
- Подключить существующие RPC и REST с передачей projectId, Idempotency-Key и необязательного If-Match без изменения прежних путей.
- Сохранять авторство verified actor; собственность комментария и управление чужим worklog проверять отдельно от project ACL.
- Обогащать авторов ограниченным текущим directory batch; отсутствующий профиль заменять «Удалённый пользователь» без прежних данных.

## Capabilities
### New Capabilities
- `tenant-issue-subresources`: комментарии и учёт времени в проверенном scope.
### Modified Capabilities
Нет.

## Impact
issue-service, api-gateway, auth-service bounded directory, добавочные proto fields и owner migration. Без активации общего стенда и merge.

Потребитель MCP: add_comment/log_work требуют UUID idempotency_key и передают его в GatewayWriteOptions. Каталог и зафиксированные схемы обновляются вместе с REST-контрактом.
