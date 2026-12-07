## Why

TAS-315 блокирует выдачу глобальной веб-сессии администратора без MFA. TAS-326 добавила защищённую очередь писем. TAS-328 соединяет проверку первого фактора, одноразовый email-код и выпуск сессии.

## What Changes

- Публичные start/verify/resend для веб-сессий, привязка к подтверждённому email и текущей версии аккаунта.
- Одноразовое подтверждение и создание сессии в одной транзакции.
- Передача письма через private delivery TAS-326, без email и кода в очереди.
- Закрытие альтернативной выдачи legacy-токенов GLOBAL_ADMIN в native-профиле.

## Capabilities

### New Capabilities

- `admin-email-mfa`: вход GLOBAL_ADMIN через подтверждение email.

### Modified Capabilities

## Impact

Auth-service, API Gateway, gRPC auth session, PostgreSQL, доверенные маршруты доставки. Подключение подтверждённой почты первого администратора выполняется в TAS-481.
