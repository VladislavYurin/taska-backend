# account-email-change Specification

## Purpose

Безопасно подтверждать новый email обычного глобального аккаунта, сохраняя его идентичность, доступ и неизменность состояния при отказах.

## Requirements

### Requirement: Только собственная web identity с повторным подтверждением
Start SHALL принимать только текущую WEB_GLOBAL/WEB_TENANT сессию собственного ACTIVE/LOCKED аккаунта со scope account:write/write. PASSWORD credential SHALL требовать currentPassword; при отсутствии пароля SHALL требоваться SOCIAL сессия возрастом не более пяти минут. GLOBAL_ADMIN SHALL получать 403 OPERATOR_REQUIRED; PAT/OAuth/MCP и чужой actor SHALL получать 403 SESSION_REQUIRED. Ошибка пароля SHALL возвращать 400 VALIDATION_FAILED с полем currentPassword, а не 401.

#### Scenario: Правильное подтверждение и отказ
- **WHEN** обычный пользователь подтверждает пароль либо свежую social-сессию, или запрос нарушает эти условия
- **THEN** допустимый start создаёт challenge на новый адрес; отказ не заменяет прежний pending email, не меняет сессии, email, membership и MFA


#### Scenario: Повторный вход без пароля
- **WHEN** у собственного аккаунта нет PASSWORD, а SOCIAL сессия старше пяти минут
- **THEN** start возвращает 403 REAUTHENTICATION_REQUIRED без требования несуществующего пароля и без нового challenge

### Requirement: Ограниченный purpose-bound код
Код CHANGE_EMAIL SHALL содержать восемь цифр, жить десять минут, связываться с account/auth/contact/password версиями и допускать пять ошибочных попыток. Start SHALL применять лимиты пять/минуту IP и десять/час аккаунт. Новый успешный start SHALL заменять прежний challenge. Resend SHALL менять код, допускаться через 60 секунд до трёх раз и сохранять исходные expiry и attempts. В SQL SHALL отсутствовать raw code/password.

#### Scenario: Попытки и повторная доставка
- **WHEN** код ошибочен, истёк, использован, заменён либо resend запрошен слишком рано
- **THEN** первые четыре ошибки дают 400 violations.code, пятая/expiry — 422 CONFIRMATION_EXPIRED; неизвестный/потраченный/чужой challenge — 404 RESOURCE_NOT_FOUND; ранний/исчерпанный resend — 429, без продления срока или сброса попыток

### Requirement: Атомарная уникальная смена
Confirm SHALL под блокировкой аккаунта повторно проверять версии/срок/purpose и глобальную уникальность canonical email. Занятый адрес SHALL давать 409 EMAIL_IN_USE на start и confirm. Успех SHALL атомарно заменить email, увеличить contact_version и сохранить single-use consume, receipt и outbox. UUID, memberships, authored data, auth_version, активные сессии и MFA SHALL сохраняться.

#### Scenario: Конкурирующие аккаунты
- **WHEN** два аккаунта подтверждают один canonical email
- **THEN** адрес получает максимум один, второй получает EMAIL_IN_USE без частичных изменений

### Requirement: Повтор результата
Одинаковый key/body/actor SHALL повторять результат 24 часа без повторного эффекта; изменённое тело/actor/operation того же key SHALL давать IDEMPOTENCY_CONFLICT. Повтор ошибочного кода с тем же key SHALL не расходовать новую попытку.

#### Scenario: Потерянный ответ и конкурирующие подтверждения
- **WHEN** ответ после commit потерян либо два аккаунта одновременно подтверждают один адрес
- **THEN** повтор возвращает прежний 204, повторные события отсутствуют; адрес получает максимум один аккаунт, другой получает EMAIL_IN_USE без частичных изменений

#### Scenario: Смена пароля между start и confirm
- **WHEN** auth/contact/password version изменена после start
- **THEN** старый код не меняет email и новый challenge требуется заново

### Requirement: Явные публичные и внутренние контракты
Канонический OpenAPI и blueprint SHALL описывать POST /api/v1/account/email-changes, /confirm и /{challengeId}/resend; start/resend SHALL возвращать challengeId, purpose CHANGE_EMAIL, expiresAt, delivery EMAIL, maskedDestination, retryAfterSeconds без секрета. gRPC SHALL получать actor только из подписанного RequestContext и MutationOptions с idempotency key. Shared stand activation SHALL оставаться отдельным rollout TAS-553.

#### Scenario: Контракт и отсутствие селектора
- **WHEN** REST клиент передаёт чужой accountId, raw code в start или неизвестное поле
- **THEN** gateway отклоняет запрос до мутации; внутренний consumer не выводит право из TENANT_ADMIN/GLOBAL_ADMIN и не меняет tenant/company данные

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
