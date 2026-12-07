# Design

## Context

Причина описана в proposal. GrpcIssueCommentService делегирует legacy-записи CommentServiceImpl. Последний пишет комментарий/history/watchers, затем OutboxEventServiceImpl требует VerifiedTenantContext. Native профиль использует отдельный TenantIssueGrpc/TenantIssueSubresourceApi. OutboxEventMapper публикует только TENANT schema v2; nullable tenant_id в legacy-таблице не означает поддерживаемую публикацию без tenant.

## Goals / Non-Goals

**Goals:** ранний стабильный отказ совместимости, отсутствие вызова доменной записи и проверенная неизменность реальной БД.

**Non-Goals:** изготовление tenant-контекста из заголовков, глобальные события вместо tenant events, восстановление classic-публикации, изменение worklogs/проектов или ослабление native ACL.

## Decisions

Проверять контекст после прежней валидации запроса внутри lazy Reactor boundary legacy comment RPC. Supplier вызывается только после успешной проверки: даже сборка доменного publisher не выполняется при отказе. Существующий GrpcExceptionHandler переносит FAILED_PRECONDITION и details.code; classic gateway отображает их в HTTP 400/ErrorResponse.

Уровень outbox сохраняет строгую проверку как второй барьер. Возможность записать tenant_id=null отвергнута: publisher требует tenant partition/envelope, поэтому это создало бы непубликуемые события. Перенос в глобальный scope или создание synthetic tenant меняет модель доступа и в задачу не входит.

Unit tests проверяют отсутствие любых взаимодействий с доменом при отказе, прежнюю валидацию и проход с verified tenant. Owned classic Compose проверяет реальные HTTP и снимки данных после каждого отказа. Существующий native subresource runner повторяется после ревью.

## Risks / Trade-offs

- Classic write остаётся недоступной → это явно описанный отказ несовместимого runtime по критериям TAS-551; не заявлять восстановление CRUD.
- Валидация/ошибка меняется для клиента → сохраняются входные проверки, стандартный HTTP 400 и details.code без нового DTO/proto.
- Ошибка проверки могла бы затронуть native → отдельный native RPC остаётся без изменений; покрывается положительным E2E.

## Migration Plan

Миграций и преобразования данных нет. Обновить issue-service и документацию gateway в одном PR. Откат приложения возвращает прежний HTTP 500, состояние БД не меняется. Shared stage не используется для тестовых записей.
