## MODIFIED Requirements

### Requirement: Только собственная web identity с повторным подтверждением
Start SHALL принимать только текущую WEB_GLOBAL/WEB_TENANT сессию собственного ACTIVE/LOCKED аккаунта со scope account:write/write. PASSWORD credential SHALL требовать currentPassword; при отсутствии пароля SHALL требоваться SOCIAL сессия возрастом не более пяти минут. GLOBAL_ADMIN SHALL получать 403 OPERATOR_REQUIRED; PAT/OAuth/MCP и чужой actor SHALL получать 403 SESSION_REQUIRED. Ошибка пароля SHALL возвращать 400 VALIDATION_FAILED с полем currentPassword и violation MISMATCH; отсутствующий пароль — REQUIRED. Без PASSWORD устаревший либо неподходящий social proof SHALL давать 403 REAUTHENTICATION_REQUIRED.

#### Scenario: Правильное подтверждение и отказ
- **WHEN** обычный пользователь подтверждает пароль либо свежую social-сессию, или запрос нарушает эти условия
- **THEN** допустимый start создаёт challenge на новый адрес; отказ не заменяет прежний pending email, не меняет сессии, email, membership и MFA


#### Scenario: Повторный вход без пароля
- **WHEN** у собственного аккаунта нет PASSWORD, а SOCIAL сессия старше пяти минут
- **THEN** start возвращает 403 REAUTHENTICATION_REQUIRED без требования несуществующего пароля и без нового challenge

## ADDED Requirements

### Requirement: Наблюдаемый остаток повторной отправки
EmailChangeChallenge SHALL включать resendsRemaining от 0 до 3. Ранний resend SHALL возвращать 429 с Retry-After, равным округлённому вверх оставшемуся cooldown. Исчерпанный resend SHALL возвращать 429 с details.reason RESEND_LIMIT без Retry-After. Точный idempotent replay SHALL сохранять исходную диагностику.

#### Scenario: Cooldown и исчерпание
- **WHEN** resend сделан через 20 секунд или после трёх успешных повторов
- **THEN** первый отказ имеет Retry-After 40, второй — RESEND_LIMIT без header; срок, attempts, code и outbox не меняются

### Requirement: Причины нарушений полей
Сервисы SHALL передавать details.violation REQUIRED, FORMAT, MISMATCH или REAUTH_REQUIRED для соответствующих ошибок поля. Gateway SHALL переносить известную причину в violations.code и безопасное английское сообщение на всех Problem маршрутах, сохраняя fallback для старых ответов.

#### Scenario: Пустое поле, формат и несовпадение
- **WHEN** обязательное поле отсутствует или пусто, значение не соответствует формату либо пароль/код не совпадает
- **THEN** ответ содержит соответственно REQUIRED, FORMAT или MISMATCH без включения введённого значения в сообщение
