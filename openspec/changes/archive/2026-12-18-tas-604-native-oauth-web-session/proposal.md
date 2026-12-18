## Why

В TAS-604 публичный OAuth завершает вход и регистрацию токенами classic. Native-маршруты смены компании и обновления токенов требуют веб-сессию auth-service.

## What Changes

Успешные OAuth exchange и signup открывают глобальную native-сессию с признаком `SOCIAL`. Ответ дополнен реквизитами веб-сессии. В режиме classic сохраняется прежняя пара токенов.

## Capabilities

### New Capabilities

- `native-social-login`: вход и регистрация через доверенного OAuth-провайдера с выдачей native-веб-сессии.

## Impact

Затронуты auth-service, gateway, gRPC и OpenAPI. Схема БД уже поддерживает `SOCIAL`. Учётные данные провайдеров на стенде относятся к TAS-539.
