# Proposal

## Why

TAS-479: в develop после TAS-327 есть восстановление пароля и версионированный контакт, и SQL trigger USER_EMAIL_CHANGED для прямых writes, но нет подтверждаемой смены email собственного глобального аккаунта. Решения владельца в TAS-555: занятый адрес — 409 EMAIL_IN_USE; GLOBAL_ADMIN использует операторский процесс TAS-481; re-auth аккаунта с паролем требует currentPassword, без пароля — SOCIAL session не старше пяти минут.

## What Changes

- Web-only start/confirm/resend смены собственного email: восьмизначный код на новый адрес, абсолютные 10 минут, пять попыток, resend через 60 секунд до трёх раз без продления срока.
- Атомарная проверка текущих версий и уникальности, receipt повторного результата, увеличение contact_version без отзыва сессий; accountId, memberships, авторство и MFA сохраняются.
- Защищённая доставка кода и уведомления на прежний адрес без секретов в outbox, USER_EMAIL_CHANGED для инвалидирования прежних назначений.
- Явные REST/gRPC контракты, проверки отказов, гонок, доставки и повторов.

## Capabilities

### New Capabilities

- `account-email-change`: подтверждение нового email собственного обычного аккаунта с re-auth, ограничениями кода и устойчивым результатом.

### Modified Capabilities

- `notification-delivery`: отдельные source-bound назначения кода нового email и уведомления прежнего адреса без секрета.

## Impact

Auth-service владеет состоянием challenge/receipt/outbox и добавочной миграцией; gateway публикует канонический REST; grpc-common-lib и notification-service обеспечивают доставку. Проверяем существующие потребители USER_EMAIL_CHANGED и регрессии recovery. Код ещё не реализован и не развёрнут. Вне scope: операторская смена GLOBAL_ADMIN (TAS-481), удаление аккаунта (TAS-461), отзыв сессий, включение native-контура общего стенда (TAS-553), изменение чужого аккаунта и tenant/B2B rollout.
