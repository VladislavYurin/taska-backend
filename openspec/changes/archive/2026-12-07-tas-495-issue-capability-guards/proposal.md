# Proposal

## Why

TAS-495 завершает применение capabilities к native issue/file handlers. Сейчас общий evaluator учитывает коммерческие и root restrictions, но authoritative task/storage excess не подключён к решениям остальных content writes.

## What Changes

- Добавить текущий внутренний quota read для issue-service без рекурсивных actor policy вызовов; неизвестные/несогласованные версии закрывают admission.
- Объединять task/storage OVER_QUOTA с независимыми причинами во всех issue mutations и новых uploads, включая прямой RPC.
- Сохранить accepted attachment lifecycle, точное различие 50/>50, реальный учёт и проверенный административный bypass.
- Добавить проверки отказов без изменений данных и собственный REST/mTLS E2E.

## Capabilities

### New Capabilities

- `tenant-issue-capability-guards`: текущие квоты и независимые ограничения content mutations.

### Modified Capabilities

Нет: существующие lifecycle uploads и recovery сохраняются.

## Impact

issue-service, tenant-service, grpc-common-lib (additive внутренний контракт), собственный harness и документация. Публичный REST не меняется. Shared native activation, уведомления и задачи других исполнителей не входят. База develop eec8b029; наличие кода в develop не означает native activation общего стенда.
