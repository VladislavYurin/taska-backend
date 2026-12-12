## Why
TAS-580 выявил десять классов IT вне матрицы. В XML NotificationHandlerIT счётчик корневого набора равен нулю при наличии выполненных вложенных тестов.

## What Changes
- Явно запускать тесты прав чтения и аудита, уведомлений, S3 и хранения данных.
- Сверять агрегаты Surefire с фактически записанными testcase.

## Capabilities

### New Capabilities
- `integration-reports` — подсчёт вложенных проверок и обязательные IT.

### Modified Capabilities
Нет.

## Impact
TAS-587, harness и документация CI. Приложения, миграции и API не меняются.
