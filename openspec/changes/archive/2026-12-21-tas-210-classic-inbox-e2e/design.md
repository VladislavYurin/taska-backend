# Design

## Context

См. proposal.md. `Local` уже создаёт одноразовый Compose с собственными PostgreSQL tmpfs, daemon identity, случайным ownership nonce и подписанным run-state. `NotificationInboxServiceImpl` classic выполняет один bulk UPDATE, а список включает общий unreadCount. Runtime-дефект не установлен; закрывается конкретный пробел приёмки.

## Goals / Non-Goals

**Goals:** использовать существующий CLI/lifecycle, считать реальные REST assertions, проверить отказ и сохранность полного маленького набора данных.

**Non-Goals:** native/tenant-storage, stage, настройки доставки, доменные события, SMTP/Telegram/Kafka, CORS и изменения runtime/миграций.

## Decisions

- Добавить local-only dispatch E2E-24; stage остаётся manual. Перед SQL seed сверить tier/environment/Compose project/actors и наблюдаемые Docker ownership/revisions. Произвольный SQL на внешнем сервере недоступен.
- Seed 41 unread M, один read M и контрольные строки O в собственной notification_db через psql stdin. UUID генерируются, времена уникальны, SQL не содержит внешних данных. Прямой seed выбран вместо генерации событий, поскольку шаг 3 сценария находится вне scope, а classic writes доменных событий требуют другого контура.
- Проверять REST snapshots, id-порядок и readAt. PATCH уменьшает 41 до 40; read-all исполняется единожды, затем отдельный идемпотентный повтор. Старые и чужие строки сравниваются целиком.
- Unit fake моделирует только собственную REST fixture и намеренно портит счётчик/массовый результат/сохранность, чтобы assertions не могли молча дать успех. Реальный Docker E2E выполняется через тот же CLI на окончательной версии файлов.

## Risks / Trade-offs

- [Seed не проверяет генерацию/доставку] → PARTIAL и явный remaining scope.
- [Общий inbox] → только fresh actors собственного RUN; ownership fail-closed до SQL.
- [Нестабильная сортировка равных дат] → у fixture уникальные createdAt.
- [Повтор SQL seed] → обычный INSERT без UPSERT; коллизия/повтор не маскируется, cleanup удаляет собственный Compose целиком.

## Migration Plan

Миграций и rollout нет. Возврат прежнего поведения — удалить local dispatch и fixture; cleanup остаётся стандартным.
