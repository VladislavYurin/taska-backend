# Proposal

## Why

TAS-327 добавляет глобальное восстановление пароля после готового delivery слоя TAS-326. Сейчас публичный recovery отмечен как deferred, а invitation token и password activation не являются recovery grant. Восстановление должно отзывать сессии identity во всех компаниях и сохранять memberships/роли.

## What Changes

- Реализовать requestPasswordRecovery (202 с одинаковым acknowledgement для неизвестного/заблокированного/существующего аккаунта) и completePasswordRecovery (204), rate limits по IP/адресу без account oracle.
- Хранить только hash ограниченного одноразового token, account/contact versions, expiry и отдельный purpose. Обеспечить concurrent consume, отказ invite token, frozen receipt для потерянного ответа и 409 на другое тело с тем же ключом.
- Атомарно менять PASSWORD credential, отзывать web/tenant/refresh/recovery grants аккаунта и выпускать безопасное security notice; другой аккаунт, memberships и роли не менять. Не выдавать сессию после reset и не обходить GLOBAL_ADMIN MFA.
- Подключить private source/durable outbox к TAS-326: opaque handle, hash-only token с воспроизводимым secret через отдельный server key, current source checks и recovery URL /reset-password?token=... .
- Добавить owner-only passwordSet в чтение собственного аккаунта, включая provider-only аккаунт без пароля. Использовать текущий PasswordValidator (default8/upper/digit/special, предел72 UTF-8 bytes BCrypt) и синхронизировать связанные blueprint поля, сохранив одну политику.

## Capabilities

### New Capabilities

- `global-password-recovery`: анонимный global recovery, purpose-bound token, атомарное изменение credentials/session revocation, source-bound email, replay и собственный password state.

### Modified Capabilities

Нет изменений требований глобального displayName и его отдельной profile_version; password state является read-only метаданными собственного аккаунта.

## Impact

Auth owns credentials/recovery/rate-limit/outbox/session state; notification-service владеет delivery и rendering private recovery ссылки; gateway владеет публичным static OpenAPI и strict REST boundary. Proto/contracts, compatibility tests и собственный REST/mTLS/fake mailbox E2E обновляются вместе.

Scope — TAS-327 и технические уточнения A99/A101/A102/A107/A108. Смена email — TAS-479, административный email MFA — TAS-328, enrollment/recovery второго фактора — TAS-481. Shared native rollout TAS-553 и очистка существующих аккаунтов не выполняются. Слияние кода не означает включение native режима общего стенда.
