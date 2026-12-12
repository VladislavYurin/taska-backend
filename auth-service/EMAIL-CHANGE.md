# Подтверждённая смена email — TAS-479

`POST /api/v1/account/email-changes`, `/confirm` и `/{challengeId}/resend` описаны в
[каноническом REST](../api-gateway/src/main/resources/static/openapi.yml) и
[proto](../grpc-common-lib/src/main/proto/v1/account-email-change.proto).

Только собственная текущая WEB_GLOBAL/WEB_TENANT сессия. PASSWORD credential требует
`currentPassword`, включая social session; без пароля нужна SOCIAL session возрастом
не более пяти минут включительно; устаревшая или неподходящая passwordless сессия получает
`403 REAUTHENTICATION_REQUIRED` (TAS-560). GLOBAL_ADMIN использует операторский процесс TAS-481
и получает `403 OPERATOR_REQUIRED`; MFA не сбрасывается. PAT/OAuth/MCP не допускаются.
Решения владельца зафиксированы в TAS-555.

Восьмизначный код доставляется на новый адрес. Срок — десять минут, пять неверных попыток.
Resend через 60 секунд до трёх раз меняет revision и код, сохраняя deadline и attempts.
Challenge включает `resendsRemaining` (3/2/1/0). Ранний resend: 429 с реальным
оставшимся `Retry-After`, округлённым вверх. Исчерпанный: 429 с
`details.reason=RESEND_LIMIT` без Retry-After. Receipt сохраняет эту диагностику.
Успешный новый start заменяет pending challenge; отказ сохраняет прежний. Start ограничен
пятью запросами/минуту IP и десятью/час аккаунт до затратной проверки пароля.

Ошибочный пароль/код: 400 VALIDATION_FAILED с полем и `violation=MISMATCH`; пустое поле —
`REQUIRED`, формат — `FORMAT`, изменившийся reauth proof — `REAUTH_REQUIRED`; пятая ошибка/expiry: 422
CONFIRMATION_EXPIRED; unknown/used/superseded/чужой challenge: 404 RESOURCE_NOT_FOUND.
Чужой или уже подтверждённый текущий адрес на start/confirm даёт 409 EMAIL_IN_USE. Принятый idempotency key/body
повторяет результат 24 часа, изменённое тело даёт IDEMPOTENCY_CONFLICT. Повтор ошибки
кода с тем же key не расходует попытку. После успешного confirm receipt проверяется
перед used/version; повтор не создаёт эффектов.

В TAS-561 обычный пользователь может указать собственный ещё не подтверждённый для FREE
адрес. Проверка текущего пароля или недавнего SOCIAL и восьмизначный код обязательны.
Confirm в этом случае только связывает подтверждение с версией контакта и погашает запрос.
Адрес, его версия, привилегии, подтверждение GLOBAL_ADMIN и сессии сохраняются.
Событие смены контакта и уведомление о смене не отправляются.
Если исходный адрес изменился, старый запрос больше не действует.

При смене адреса auth транзакционно меняет email/contact_version, consume, receipt и outbox.
Последняя версия контакта становится подтверждённой для FREE в той же транзакции. UUID,
memberships, авторство, profile_version, auth_version и сессии сохраняются. PASSWORD
hash/re-auth вычисляется вне SQL transaction на boundedElastic, затем версии/hash
перепроверяются под user lock. Canonical unique index защищает также конкурентные
legacy signup; исторические дубликаты останавливают миграцию без слияния identity.

Внешний отдельный key ring: `taska.b2b.account-security.keys` (`kid:base64-32-byte-key`,
через запятую) и `taska.b2b.account-security.active-key`. Не использовать signing/recovery
ключи. Пустая конфигурация закрывает новые команды; некорректная непустая прерывает startup.
При rotation сохранять прежние ключи минимум до конца receipt TTL (24 часа).

Outbox содержит только opaque refs либо non-PII USER_EMAIL_CHANGED/contactVersion.
Native ingress и Kafka outbox используют один canonical envelope, включая eventId и occurredAt.
Private source подтверждает event/ref/purpose/revision и current versions, секрет существует
только в памяти защищённого RPC и transport. После confirm отдельный EMAIL_CHANGE_SECURITY
направляется на прежний зафиксированный email без кода/ссылки/нового адреса. Обычные
notification flags не блокируют эти назначения. Kafka consumer инвалидирует старый legacy
email/version и queued email до следующего чтения preferences. Native ingress обновляет
current contact без лишнего welcome/security inbox. Исторический email-bearing event
сохраняет совместимость.

Dispatch opt-in: `taska.b2b.account-security.dispatch-enabled`, delay 30 секунд;
защищённый RunOutbox требует self auth-service/ACCOUNT_SECURITY/account-security:dispatch.
Сеть выполняется после commit, вне SQL transaction, lease 60 секунд, bounded retry.
Cleanup сохраняет receipts 24 часа, удаляет challenge с PII после 8 дней за пределами
семидневной доставки security notice. Включение native общего стенда остаётся TAS-553.
Откат миграции не требуется для выключения dispatch/endpoints; применённые changesets
не переписываются, предыдущие binaries не поддерживают новые private enum purposes.
