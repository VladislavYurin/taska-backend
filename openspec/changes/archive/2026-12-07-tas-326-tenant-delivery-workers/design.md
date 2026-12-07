# Design

## Context

См. proposal.md. База — TAS-325: FORCE RLS requests, account queue, contact/binding versions и signed source ingress уже существуют; classic queues сохраняют прежнюю схему. Native не имеет безопасного broker identity bridge, поэтому raw Kafka остаётся выключенным. Replay производится через тот же signed ingress с неизменным envelope.

## Goals / Non-Goals

Goals: транзакционные claims и CAS completion; current authority вне SQL transactions; одинаковая worker state machine для tenant и account, отдельные purpose пути. Non-goals: создание invitations/recovery/login, shared native activation TAS-553 и гарантии exactly-once внешнего SMTP.

## Decisions

- Append-only 0002 дополняет requests/account queue lease epoch, attempts, accepted_at, due/lease_until и safe last_error. Existing requests остаётся canonical tenant channel queue вместо второй копии notification_deliveries; email attempts отдельные append-only записи. RLS защищает tenant queue/attempts/private invitation, global таблицы имеют явные методы.
- Private producer enqueue передаёт UUID handle вместо токена/email. Prepare RPC contract обязателен для будущих TAS-335/327/328: source проверяет current invitation/challenge перед возвратом минимального closed template. Отсутствующий producer endpoint даёт retry/безопасный отказ, не fallback в classic SQL.
- Worker вызывается purpose-bound private RPC notification-service→self для заданной компании либо global account purpose. Scheduler использует ограниченный явно настроенный tenant allowlist; обход всех компаний с привилегированной ролью запрещён. Ручной вызов имеет те же guards.
- Двухминутный lease превышает network timeout; network вне transaction, затем CAS с epoch и current lease. Стабильный delivery ID/SMTP Message-ID сохраняется при повторе. Crash после send допускает повтор внешней доставки; durable completion один.
- PENDING ordinary проверяет current flags/preferences и атомарно становится ACCEPTED; accepted retry не проверяет ordinary flag повторно, но всегда проверяет ACL/destination. Revoked — CANCELLED; dependency failure — accepted retry с backoff без ложного delivered.
- Нельзя брать business preview из неавторизованной inbox строки. После current ACL используется фиксированный минимальный текст с tenant ID; inbox-off не требует скрытого inbox. Секреты private RPC передаются только в память transport; SQL/log/error хранят opaque handle и closed error code.

## Risks / Trade-offs

- SMTP crash after send → at-least-once, стабильный Message-ID и явная документация.
- Изменение authority после read → короткая проверка перед send и повтор на каждой попытке; общей distributed transaction нет.
- Producer private implementation в следующих задачах → contract tests с fake source и runtime fail closed до его появления.

## Migration Plan

Отдельная native append-only migration, classic не меняется. Локальный owned stack и fake transports проверяются до PR. Shared profile и managed trust edges включаются только отдельным rollout TAS-553; rollback сохраняет native DB/receipts и выключает workers.
