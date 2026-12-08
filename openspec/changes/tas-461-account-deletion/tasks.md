## 1. Контракт и tenant integrity

- [x] 1.1 Добавить typed protobuf/trust boundaries, cross-company prerequisites и durable offboarding с RLS/миграциями.
- [x] 1.2 Подключить stable user guards и offboarding exclusions ко всем текущим membership/owner/company writers; проверить реальные PostgreSQL races и отказы без изменения состояния.

## 2. Подтверждение и access closure

- [x] 2.1 Реализовать auth challenges/rates/proofs/receipts, durable intent/fence saga, tombstone и idempotent retry после закрытия доступа.
- [x] 2.2 Добавить source-bound EMAIL/TELEGRAM delivery, discovery и current binding checks без fallback; проверить совместимость прежних purposes.
- [x] 2.3 Опубликовать три web-only REST операции, синхронизировать canonical OpenAPI/blueprint и ошибки 400/409/422/504.

## 3. Проверка и завершение

- [x] 3.1 Выполнить применимые harness/module/IT checks, реальные PostgreSQL failure/concurrency/upgrade проверки и собственный локальный E2E; проверить фактические XML counts и skips.
- [ ] 3.2 Создать отдельный PR, провести ревью текущего head и разобрать AI/CI замечания; после финальных исправлений повторить затронутый E2E.
- [ ] 3.3 Синхронизировать основные specs, сверить выполнение требований и подготовить проверенный PR к разрешённому merge.
