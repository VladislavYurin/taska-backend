# Вход глобального администратора по email

В native-профиле `POST /api/v1/auth/web-sessions` проверяет пароль. Аккаунт `USER` получает
обычную глобальную сессию. Для `GLOBAL_ADMIN` ответ содержит `challengeId`, маску адреса,
срок действия и время до следующей отправки. Токены появляются после
`POST /api/v1/auth/mfa/challenges/{challengeId}/verify` с восьмизначным кодом.
`POST /api/v1/auth/mfa/challenges/{challengeId}/resend` повторно отправляет письмо.
Все три команды принимают UUID в `Idempotency-Key`.

Срок кода составляет 10 минут. Допускаются пять неправильных кодов и до трёх повторных отправок
с интервалом 60 секунд без продления срока. Повтор ошибки с тем же ключом не расходует новую
попытку. Новый ключ первого фактора возвращает действующий challenge с тем же лимитом проверок.
Запросы к одному действующему challenge сериализуются по строке аккаунта и challenge.
Подтверждение и выпуск глобальной сессии с `ADMIN_EMAIL_MFA` фиксируются одной транзакцией.
Повтор использованного кода с любым ключом отклоняется. Ротация refresh сохраняет признак MFA исходной сессии.

Auth-service принимает только актуальный адрес с `email_verified_at`. Смена адреса сбрасывает
отметку и инвалидирует текущий challenge вместе со сменой `contact_version`. Миграция оставляет
существующие адреса неподтверждёнными. Подключение первого администратора и восстановление
подтверждённой почты выполняются через [операторскую процедуру TAS-481](ADMIN-EMAIL-ENROLLMENT.md).
Изменение поколения аутентификации также отзывает незавершённое подтверждение. Если поколение
меняется между проверкой первого фактора и созданием challenge, API возвращает
`401 AUTHENTICATION_REQUIRED`. Клиент начинает вход заново. Для отклонённого MFA challenge
код остаётся `INVALID_MFA_CHALLENGE`.
При включённых B2B-сессиях прежние password, refresh и social маршруты не выдают
администратору legacy-сессию. Classic до отдельной активации сохраняет прежний контракт.

## Доставка

Auth-service сохраняет ожидающую доставку вместе с challenge. Фоновая отправка передаёт
notification-service только идентификаторы и срок. При неизвестном результате повтор использует
те же идентификаторы после 10-секундной паузы и в пределах срока challenge. Лог фиксирует
категорию ошибки RPC. Перед отправкой worker запрашивает код и текущий email в auth-service.
Код защищён HMAC и не входит в очередь, события, журналы или ошибки. При ротации
`TASKA_B2B_REFRESH_RECEIPT_KEY` старые коды становятся недействительны.

Нативному контуру требуются два точных mTLS/JWS-разрешения с `SERVICE` и `tenantMode=NONE`.

| Инициатор → получатель | RPC | Action | Purpose | Scope |
|---|---|---|---|---|
| auth-service → notification-service | `ru.taska.b2b.v1.NotificationDeliveryService/EnqueueAccountPrivate` | `enqueueAccountPrivateDelivery` | `NOTIFICATION_INGEST` | `notifications:publish` |
| notification-service → auth-service | `ru.taska.b2b.v1.PrivateDeliverySourceService/Prepare` | `preparePrivateNotificationDelivery` | `NOTIFICATION_DELIVERY` | `notifications:prepare` |

Используются `taska.b2b.sessions.enabled=true`, настроенный доверенный transport
и `notification.native-delivery.scheduler-enabled=true`. Если адрес или порт notification-service отличаются от стандартных, используются
`taska.domain.notification-service.host` и `taska.domain.notification-service.port`.

Проверка с собственной PostgreSQL и SMTP-фикстурой:

```sh
python3 scripts/harness/admin_email_mfa_e2e.py
```
