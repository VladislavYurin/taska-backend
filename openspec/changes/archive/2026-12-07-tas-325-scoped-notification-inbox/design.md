# Design

## Context

См. proposal. Нативные project/issue/auth/Root authority уже существуют. Старые notification services используют общие таблицы и channel binding; applied migrations сохраняются. TAS-326 ещё не реализует native dispatch/broker adapter; shared native activation остаётся TAS-553.

## Goals / Non-Goals

**Goals:** полная изоляция inbox/preferences/dedup, актуальный доступ к данным, purpose-bound admission и durable pending delivery intent.
**Non-Goals:** SMTP/Telegram dispatch/retry, fake delivered, бизнес-дата notice, включение общего native стенда, backfill старых сообщений.

## Decisions

- Opt-in `tenant-storage` с отдельным clean-schema changelog, migrator/app-role и FORCE RLS. Classic профиль и прежние migrations не переписываются; существующая БД не сбрасывается и не переопределяется.
- Tenant tables: notifications/preferences/processed_events/notification_delivery_requests; global tables: account_notification_settings/account_notifications/account_processed_events/account_message_deliveries и Telegram challenges/updates. Natural keys включают tenant/producer/event/user/purpose; receipt hash защищает от смены payload.
- Существующие user RPC/REST сохраняются. Native inbox service получает current actor от auth, membership от Root и текущую project visibility до SQL page/count/mark. Private bounded project-scope RPC дополняет ProjectRecipientService; source identity — notification-service, purpose membership. Metadata не выдаётся до current checks.
- Отдельный private auth ContactService отдаёт только назначенному notification sender текущие email/active/contact_version. RpcActorFacts остаётся без PII. Append-only auth migration вводит monotonic contact version при смене email; notification cache не может откатиться от задержанного snapshot. Пользовательский email из RPC не авторизует изменение адреса.
- Ordinary admission использует существующий pure NotificationFactory, но проверяет текущие project/member recipients и contact до сохранения/enrichment. INBOX/EMAIL/TELEGRAM и preferences независимы, Telegram на FREE без paywall. Отклонённые/отключённые каналы не превращаются в backlog при replay.
- События принимаются signed service ingress с verified producer identity, tenant/global scope и purpose NOTIFICATION_INGEST. Native Kafka listener/legacy dispatch не запускаются автоматически: authenticated broker adapter и dequeue — TAS-326. Отсутствующий producer bridge не считается проверенным Kafka E2E.
- CreateOwnerNotice — отдельный billing-only RPC с закрытым purpose, current owner membership от Root и frozen idempotent receipt. Inbox и EMAIL/PENDING создаются локально атомарно; ошибки последующей доставки не откатывают inbox. Public read повторно проверяет current owner.
- Глобальные Telegram challenge/update операции сохраняют одну binding; common persistence использует явный account table adapter в native режиме. Ordinary prefs не являются свойствами binding. Reply requests сохраняются глобально без отправки native legacy worker.
- Network primary reads выполняются до локальных DB effects; короткие grants проверяются после ожидания локальных locks. Public response фильтрует доступ по текущей authority даже для сохранённого сообщения. Каналы pending до действительного acceptance в TAS-326.

## Risks / Trade-offs

- Missing source/edge → отказ UNAVAILABLE, без fake actor/member/plan.
- Смена ACL между admission и commit → bounded source lease и повторный current guard на чтении/dequeue; нет распределённой транзакции.
- Existing classic data → native startup требует выделенную чистую БД, без автоматического destructive clean/backfill.
- Новые optional поля/enum → проверить gateway consumers, static OpenAPI parity и legacy tests.

## Migration Plan

Аддитивные proto/REST, append auth contact migration, opt-in notification clean schema. Сначала private auth/project reads и trust edges, затем native notification. Shared rollout/данные не переключаются этим PR. Откат native runtime сохраняет durable inbox/receipts; несовместимая старая схема не подключается вместо native. Native delivery requests остаются pending до TAS-326.
