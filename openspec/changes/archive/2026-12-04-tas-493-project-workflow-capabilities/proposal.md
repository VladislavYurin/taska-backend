## Why
TAS-493 требует единых финансовых ограничений и глобальных флагов в project/workflow handlers. В develop a1e4d0b guards уже подключены отдельными задачами, но сквозная приёмка READ_ONLY, прямых RPC и административного обхода между владельцами не подтверждена одним набором.

## What Changes
- Проверить применение существующего guard в project/workflow операциях.
- Активировать native mutations типов: metadata/reorder, создание с workflow binding и удаление с migration/receipt. Текущая transport-заглушка прямо относит активацию к TAS-493.
- Добавить owned сквозные проверки отказов без изменения данных/квот, финансового allowlist удаления и административного аудита.
- Описать реализованные границы без нового paywall для FREE.

## Capabilities
### New Capabilities
### Modified Capabilities
- `tenant-restrictions`: применение финансового READ_ONLY и глобальных флагов к project/workflow handlers.

## Impact
project-service, workflow-service, issue-service, общий capability evaluator и потребители существующих RPC; собственный native harness и документация. Публичный REST сохраняется. Native handlers и журналы подключаются без legacy доступа к БД; при необходимости внутренние протоколы и схемы дополняются совместимо. Незамерженные PR других задач не включаются. Не меняются тарифы, лимиты, guard других доменов, deployment и merge. Стенд не проверен и не изменяется. Нерешённых бизнес-вопросов в этой карточке нет.
