# Tasks

## 1. Durable state и даты

- [x] 1.1 Добавить append-only change_notices, subscription created_at и минимальный global subscriber routing/cursor с guard/backfill; PG tests проверяют миграцию, окончательный RLS A/B, запрет index DML и bounded scan/restart.
- [ ] 1.2 Реализовать prepare/receipt/apply под subscription lock, FREE/paid monthly boundary и supersede; PG/clock tests проверяют точное effectiveAt, short month, concurrent apply, unchanged invoices/periods/usage и nullable paid anchor. Документировать clock и rollback.

## 2. Обязательное уведомление и worker

- [ ] 2.1 Расширить owner admission durable inbox receipt и подключить current-owner CreateOwnerNotice вне SQL transaction; PG/signed tests проверяют lost response, owner race, outage и email failure без сдвига clock; описать compatibility.
- [ ] 2.2 Добавить exact-purpose worker RPC и opt-in scheduler с fresh tenant authority, bounded cursor/retry; тесты проверяют issuer/purpose/scope/tenant refusal и охват нескольких batch без starvation. Документировать trust/settings.

## 3. API и effective entitlement

- [ ] 3.1 Добавить отдельные announced terms в subscription proto/REST/OpenAPI/blueprint и refresh due notices; consumer/HTTP tests проверяют видимость даты/новых условий, прежние scheduled fields и A/B boundary.
- [ ] 3.2 Подключить applied terms к entitlement/invoice selection без изменения immutable financial snapshots; PG/capability tests проверяют до/на effectiveAt, paid coverage и READ_ONLY при превышении с сохранением lifetime counters.

## 4. Интеграция и ревью

- [ ] 4.1 Выполнить применимые harness module/явные PG IT и docs/strict checks, проверить реальные testcase/results; сохранить evidence вне Git.
- [ ] 4.2 Добавить и выполнить owned signed REST/PG/private SMTP E2E с собственными companies/owner, retry/clock/apply/state preservation и cleanup; повторить после финальных исправлений/ревью.
- [ ] 4.3 Провести актуальные ручное/AI review и required CI PR, устранить подтверждённые дефекты; проверить отсутствие незакрытых blockers и повторить затронутые проверки.

## Workflow follow-up

- Синхронизировать main spec и архивировать завершённый change; strict/docs validation.
- Отдельный PR TAS-483 в develop, normal merge после required checks в рамках разрешения пользователя; Jira Done и итог согласованной пятёрки.
