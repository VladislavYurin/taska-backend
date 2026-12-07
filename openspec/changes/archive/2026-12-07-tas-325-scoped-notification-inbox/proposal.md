# Proposal

## Why

TAS-325 должна изолировать inbox/preferences/dedup по компании и проверять текущего получателя. В develop a258fffc есть частичный tenant filter inbox, но preferences, processed_events и каналы остаются глобальными; наличие tenant_id не доказывает изоляцию.

## What Changes

- Native notification storage на чистой выделенной БД с app-role/FORCE RLS, без присвоения старым строкам выдуманной компании.
- Inbox/read-one/read-all/count и ordinary opt-ins по (tenant,user); additive inAppEnabled и effective channel availability.
- Текущие actor/membership/project-recipient проверки; ссылки/DTO однозначно содержат компанию.
- Отдельные global contact/Telegram binding и account security inbox/dedup. Контакт берётся из отдельного purpose-bound auth primary API; RpcActorFacts остаётся без PII.
- Signed service-only ingress с dedup tenant/producer/event и отдельным mandatory owner notice receipt; inbox и pending email независимы от ordinary opt-out.

## Capabilities

### New Capabilities

- `tenant-notification-inbox`: изоляция inbox/preferences, текущие получатели и раздельные purpose receipts.

### Modified Capabilities

Нет. Ordinary SMTP/Telegram dispatch/retries и broker-to-native ingress adapter — TAS-326. Бизнес-дата изменения тарифа — TAS-483.

## Impact

notification-service, additive grpc contracts, auth contact read/version, project recipient primary allowlist, api-gateway DTO/mapping/OpenAPI, owned PostgreSQL/REST/mTLS tests и документация. Native профиль не переключает общий стенд: TAS-553 оставлена открытой владельцем. Classic хранение и доставка сохраняются; применённые миграции не переписываются.
