# Design

## Context

PrimaryIssueAccess и PrimaryAttachmentPolicy уже используют TenantDecisionFacts и общий evaluator. Frame содержит текущий billing и root membership restrictions, но не authoritative lifetime/storage excess. Lifetime admission вызывает access под issue lock; Root reserve вызывает attachment policy под root lock.

## Goals / Non-Goals

**Goals:** закрыть остальные content writes с онлайн primary read, сохранить 50/>50 и accepted lifecycle.
**Non-Goals:** доставка quota events, shared native activation, изменение paid periods, аватары и работы других исполнителей.

## Decisions

- Выбран authoritative reconciliation на каждое решение, допустимый входом TAS-460. Отдельный publisher не требуется для корректности без кеширования quota allow.
- Issue читает MAX живых counters в своей БД без lock; limit берётся из уже сверенного текущего entitlement. Это работает и под create admission lock, без обратного RPC в issue.
- Новый service-only ContentQuotaService читает Root storage ledger без мутаций, блокировок и actor policy callback. Атомарный SQL считает committed effects и active reservations; условия — текущий billing. Exact managed service identity/purpose/scopes и tenant обязательны. Ответ не содержит file/project/user данных.
- Internal snapshot не вызывает публичный GetTenantQuotas или attachment policy: иначе Root reserve→issue policy→Root lock образует deadlock. Missing primary/version mismatch закрывают admission.
- Scope actor/ACL проверяется до quota reconciliation; результат объединяется с membership independent restrictions через immutable Frame. Administrative decision остаётся у evaluator, без role bypass.
- Новые uploads используют aggregate. Principal lookup/replay/accepted finish продолжают свой lifecycle. Direct delete проходит PrimaryIssueAccess, project cleanup — отдельную purpose authority.

## Risks / Trade-offs

- Дополнительный online RPC → deadline 5s, fail closed, без повторного эффекта.
- Смена entitlement между источниками → отказ UNAVAILABLE до согласованного повторного чтения; без permissive provider.
- Квоты разных сервисов не образуют распределённую транзакцию → собственный admission остаётся атомарным у владельца, общая проверка повторяется при domain authorization.

## Migration Plan

Аддитивный proto, без миграций БД. Сначала Root RPC и trust edge issue-service→tenant-service billing/read; затем issue. Неполная выкладка закрывает новые mutations. Откат issue возвращает прежнее поведение; accepted operations сохраняются. Общая native активация требует отдельного TAS-553.
