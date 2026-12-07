# Design

## Context

Мотивация и область — в proposal.md. Native issue-service использует `TenantTransactionExecutor`, FORCE RLS, `TenantIssueAccess` с короткоживущим permit и существующий `TenantIssueGrpc`. Legacy запрещает межпроектные связи. REST/proto связей уже определены, native overrides пока отсутствуют. `issue_history` сейчас читает все события доступной задачи, а native outbox допускает только aggregate_type ISSUE.

## Goals / Non-Goals

**Goals:** завершить native путь в существующей архитектуре; оба конца проверены перед транзакцией, SQL повторно проверяет tenant/project и срок permit; эффекты коммитятся вместе. Версии задач защищают совместимость с patch и другими subresources.

**Non-Goals:** новый межпроектный продуктовый контракт, перенос legacy данных, синтетические tenant-контексты и изменение системного протокола событий.

## Decisions

1. Отдельные native store/API и три overrides вместо обращения к legacy repositories: иначе теряются RLS/session/tenant инварианты. LINK_READ классифицируется как чтение, все LINK_* используют существующий административный путь authority.
2. Одна таблица `issue_links` с tenant/project/source/target, составными FK на обе задачи и ON DELETE CASCADE для штатной очистки. Уникальные активные индексы сохраняют directed и undirected семантику. Применённые changesets не меняются.
3. До записи получить authority на каждый конец; разные проекты маскировать как NOT_FOUND. Внутри транзакции блокировать обе задачи в стабильном порядке UUID, повторно проверить принадлежность и permits. Это сериализует reverse create/delete и конкуренцию с удалением задачи. Ошибка unique преобразуется в ALREADY_EXISTS после rollback, повтор удаления — NOT_FOUND.
4. Для каждой затронутой задачи увеличивать version и записывать собственный history/outbox ISSUE. Payload содержит linkId, sourceIssueId, targetIssueId, issueId, projectId, actorUserId, linkType и version без summary/профилей/текста. Сеть и проверки primary выполняются до транзакции.
5. Список/details строятся из join обеих активных задач того же tenant/project и текущей authority. История фильтрует события LINK_CREATED/LINK_DELETED через linkId и обе активные задачи того же проекта. Мягко удалённую цель разрешено только очищать по прежним правам проекта; её preview не возвращается. Новая pagination не вводится: текущий контракт возвращает список без отдельных total/page полей.

## Risks / Trade-offs

- Устаревший permit между primary и БД → короткий срок и повторная проверка в транзакции; стандартная граница проекта сохраняется.
- Блокировки обратных пар → единый порядок UUID и проверки concurrent create/delete на настоящем Postgres.
- FK могут мешать purge → ON DELETE CASCADE и проверка удаления собственных fixtures, RLS ограничивает tenant.
- Изменения версии обеих задач повышают вероятность обычного version conflict → ожидаемое безопасное поведение при конкурентной записи, документируется и проверяется.
- Удалённая цель в старом history → фильтрация до ответа, история других событий не меняется.

## Migration Plan

Добавить отдельный changeset и штатные protect/audit scripts. Проверить новую и повторно запускаемую миграцию app LOGIN, FORCE RLS, отсутствие cross-tenant FK и cleanup. Новые поля публичного API не требуются. Откат приложения оставляет новую таблицу; данные и применённые миграции не удаляются. Merge в develop запускает штатный deployment; результаты E2E на собственном Compose не выдаются за проверку общего стенда.
