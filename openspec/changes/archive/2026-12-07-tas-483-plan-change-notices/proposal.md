# Proposal

## Why

TAS-483: публикация версии каталога сейчас сохраняет immutable version и outbox, но не предупреждает существующие компании и не переводит их на новые условия. Нужен отдельный согласованный clock от обязательного inbox, чтобы публикация и сбои email не меняли действующие условия досрочно.

## What Changes

- Durable tenant notices с receipt обязательного owner inbox, фиксированным warning period (default 30 полных суток) и effectiveAt. Доставка email использует TAS-325/326 независимо от даты применения.
- FREE: effectiveAt=inboxCreatedAt+warning. Paid: первая индивидуальная UTC monthly anchor boundary не раньше этой даты. Применение повторяемое, под subscription lock.
- Purpose-bound worker охватывает все зарегистрированные billing subscriptions через ограниченный каталогом routing index UUID; финансовые tenant tables сохраняют FORCE RLS и отдельные verified tenant transactions. Никаких cross-tenant financial reads и ручного allowlist для полного охвата.
- API subscription показывает объявленную версию, условия и effectiveAt отдельно от добровольного scheduled plan change. Immutable invoices/paid history и накопительные counters сохраняются.
- PostgreSQL tests, signed boundary/REST consumer checks и owned E2E проверяют дату, retry/restart, financial snapshots и READ_ONLY через существующий quota evaluator.

## Capabilities

### New Capabilities

- `plan-terms-notices`: обязательное уведомление и отложенное применение опубликованных условий существующим компаниям.

### Modified Capabilities

Нет изменений требований существующих specs. Delivery продолжает обязательный owner inbox/email контракт TAS-325/326.

## Impact

Billing catalog/subscription/entitlement, новая append-only billing migration, additive proto/REST subscription fields, notification admission receipt и existing managed trust adapters. Исходная версия: develop 5865b05e71850dae9be86c6b808f46d008dbb9a9. Бизнес-источники: Jira TAS-483, Confluence B06/B13, state-machines L08; они задают default warning и вычисление границы.

Не входят изменение финансовой истории, новые платежи/Stripe, сброс usage, UI implementation, shared native rollout TAS-553 и задачи TAS-488/461. Реализованное/слитое поведение отделяется от фактически включённого на стенде.
