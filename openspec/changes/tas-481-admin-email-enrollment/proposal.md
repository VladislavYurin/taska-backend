## Why
Первый GLOBAL_ADMIN не имеет подтверждённой почты и не может завершить MFA. Нужен операторский bootstrap/recovery без публичного обхода.
## What Changes
Отдельный purpose-bound код с доставкой новому адресу, точная операторская service identity или другой действующий GA с MFA; атомарная смена почты, security version, отзыв доступов и аудит.
## Capabilities
### New Capabilities
- `admin-email-enrollment`: подтверждение административной почты.
### Modified Capabilities
## Impact
Auth, gRPC, notification delivery, миграция и операторский backend adapter.
