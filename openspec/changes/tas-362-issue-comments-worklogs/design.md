## Context
База — свежий develop a1e4d0b2. TAS-321/343 закрыты; незалитый TAS-344 не входит в базу. Native TenantIssueAccess и TenantTransactionExecutor уже обеспечивают текущие capabilities и tenant-транзакции.

## Goals / Non-Goals
Закрыть вложенную цепочку project→issue→comment/worklog, VIEWER чтение, actor/author ограничения, CAS и повторы. Не реализовывать удаление аккаунта, глобальный поиск профилей или legacy backfill.

## Decisions
Gateway передаёт projectId из URL в подписанном body. Добавочные поля ожидаемой версии и idempotency key сохраняют совместимость: If-Match применяется при наличии, без него используется версия предварительного чтения; ключ берётся из Idempotency-Key либо requestId. Receipt привязан к tenant/actor/action/resource и хэшу тела; повтор проверяет актуальный доступ до возврата сохранённого результата.
Изменения сериализуются блокировкой задачи. Данные, версия, totals spent/remaining, история без свободного текста/профилей, outbox и административный аудит фиксируются одной транзакцией. Отказ любой части откатывает всё. Комментарии и worklogs имеют мягкое удаление и composite FK на tenant/project/issue.
Обычные комментарии изменяет только автор; GA administrative path сохраняет реального actor. Для чужого worklog требуется существующее manage-worklog право (O/T/A). Viewer не пишет. Архив/удаление задачи запрещают обычную запись.
Directory получает только UUID выбранной scoped страницы, проверяет текущее membership и не восстанавливает прежний профиль из snapshots. Произвольный текст комментария остаётся исходным.

## Risks / Trade-offs
Нужны согласованные producer/consumer proto и явные managed trust edges. Необязательный If-Match сохраняет прежних клиентов; явная версия нужна для защиты от устаревшего клиентского редактирования.

## Migration Plan
Только новый changeset после текущего develop. Профиль tenant-storage и доверенный транспорт, прежний профиль сохраняется. Очистка E2E только своих ресурсов.
