# Design

## Context

Baseline develop 51aeb232 содержит auth contact_version/password_version, native web sessions, recovery store и private notification ingress. Auth владеет identity, notification-service — очередью/transport. USER_EMAIL_CHANGED уже создаётся миграционным SQL trigger для прямых email writes; legacy consumer ожидает email snapshot. Новый owner command связывает event UUID с этим trigger, сохраняя один transactional event без PII и прежнее поведение legacy writes. TAS-555 закрыта решениями пользователя. Новый код ещё не развёрнут.

## Goals / Non-Goals

Goals: три owner-only команды, bounded proof/re-auth/replay, атомарность, безопасная доставка и инвалидирование устаревших адресов.
Non-Goals: TAS-481 operator recovery, TAS-461 deletion, auth generation revoke, company rollout TAS-553, изменение membership/авторства.

## Decisions

Добавочная миграция auth создаёт email_change_challenges, receipts, outbox; applied migrations неизменны. Challenge хранит pending/old email только у владельца identity, версии и key id; HMAC purpose/account/challenge/revision даёт воспроизводимый восьмизначный код без raw secret at rest. Отдельный внешний account-security key ring не переиспользует access/recovery ключи. Ключи старых живых challenges сохраняются при rotation.

Re-auth читает текущую PASSWORD credential и считает BCrypt/Argon2 на boundedElastic вне SQL transaction. Затем под блокировкой user повторно проверяются credential/hash/version и текущая сессия. Для SOCIAL проверяются created_at/assurance/current generation в DB. Все команды требуют текущую собственную web session и scope; GA self-service запрещён.

Receipt lock предшествует user lock. Replay проверяется до consume/version check и хранит HMAC тела/actor/operation плюс безопасный outcome. Ошибочные attempts и receipts коммитятся через outcome, DomainException создаётся после commit. Сериализация target canonical email и уникальный canonical DB index защищают confirm от гонок; index migration fail-closed при исторических дубликатах. Start failure не supersede прежний challenge. Resend сохраняет expiry/attempts, меняет revision и invalidates старый delivery.

Confirm меняет только email/contact_version/updated_at, consume и два outbox эффекта. Private outbox не содержит email/code; source проверяет event/ref/purpose/revision и актуальные версии. Security notice использует старый адрес из auth challenge и не содержит secret. Существующий единственный PrivateDeliverySource RPC маршрутизирует recovery и email purposes, исключая дублирующий descriptor/двойной replay guard. Сетевая доставка выполняется после commit, вне SQL transaction, с lease/retry.

USER_EMAIL_CHANGED публикуется через durable auth outbox с UUID/contactVersion без PII. Consumer отменяет старые queued legacy назначения и инвалидирует cached email; authoritative current contact остаётся auth. Legacy email-bearing события сохраняют совместимость. Native consumer не создаёт ложное welcome notification из смены email.

REST источник — api-gateway static OpenAPI, blueprint синхронизируется; proto дополняется новыми сообщениями/enum без перенумерации. API не принимает target user/session/IP из JSON, IP определяет trusted gateway. Стабильный accountId сохраняет memberships/авторство. Включение native на общем стенде не входит в эту задачу.

## Risks / Trade-offs

HMAC key ring обязателен для start/confirm/prepare; отсутствие/утрата ключа даёт безопасный 503, не обход проверки. Код ограничен 10 минутами/5 попытками, receipt хранится 24 часа; bounded cleanup удаляет старые challenge/PII после окна доставки. Отдельная миграция canonical uniqueness может остановить startup при старых неоднозначных email: требуется ручное разрешение данных, автоматическое слияние identity запрещено. Приватный source использует короткий five-second lease как существующая доставка.

Проверки: реальные PostgreSQL migrations/transaction/unique/replay/attempts/concurrency, signed RPC authority, REST validation/parity, notification private transport и USER_EMAIL_CHANGED invalidation, owned local E2E с fake SMTP и regression recovery. После final review повтор затронутого E2E на окончательном runtime tree; current CI/AI перед обычным merge develop.
