# Tasks

## 1. Recovery state и credential transition

- [x] 1.1 Добавить append-only global recovery schema, key ring и валидируемый reset URL; проверить миграцию PostgreSQL и отсутствие plaintext secrets в persistence.
- [x] 1.2 Реализовать start/complete receipts, expiry/purpose/version/rate limits и atomic password/session reset; IT проверяет unknown accounts, provider first password, replay/conflict, competing consume и неизменность другой identity.
- [x] 1.3 Закрыть classic JWT/session issuance/refresh races с reset, сохранив account lock ordering; regression tests проверяют stale proof, generation и отсутствие stale credential overwrite. Описать совместимость старых JWT.

## 2. Защищённые контракты и доставка

- [x] 2.1 Добавить signed anonymous recovery RPC и own password state, SERVICE purpose/route policies; consumer tests проверяют чужой actor, service, tenant и scope.
- [ ] 2.2 Подключить source-bound private Prepare/outbox и security notice к delivery TAS-326; integration tests проверяют retry/revocation/contact fence/flags и отсутствие секретов в queues. Документировать keys/TTL/rollout без активации TAS-553.
- [x] 2.3 Добавить public REST endpoints и optional own passwordSet, синхронизировать authoritative OpenAPI и blueprint; gateway tests проверяют strict input, generic ack, 422/409/429, owner-only marker и общий password policy.

## 3. Сквозная проверка и ревью

- [x] 3.1 Выполнить применимые harness checks и явные PostgreSQL IT, проверить свежие testcases и контракты потребителей.
- [ ] 3.2 Добавить и выполнить owned local E2E через private mailbox: request/mail/complete/old sessions/new password/idempotency/другая identity; проверить cleanup и сохранить санитизированный отчёт вне Git.
- [ ] 3.3 Провести ручное и актуальное AI review PR, устранить подтверждённые дефекты, повторить затронутые проверки и E2E на финальном runtime head; required CI и блокирующие threads должны быть закрыты.

## Workflow follow-up

- Синхронизировать spec, архивировать change и проверить docs/strict validation.
- Слить в develop при зелёных required checks в рамках разрешения пользователя; обновить Jira и перейти к следующей свободной задаче текущей пятёрки.
