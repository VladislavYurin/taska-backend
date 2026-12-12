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
Ротация refresh сохраняет признак MFA исходной сессии.

## Повторы и выход (TAS-566)

После пароля, обмена OAuth и resend поле `resendsRemaining` показывает от трёх до нуля
доступных повторных отправок. При 429 `MFA_RETRY_LATER` сервер возвращает
`details.retryAfterSeconds` и `Retry-After` с округлением вверх. После пяти неверных
попыток новый вход ждёт до истечения текущего запроса. Для исчерпанного лимита повторных
отправок сервер возвращает `details.reason=RESEND_LIMIT` без срока ожидания.

При 401 `INVALID_MFA_CHALLENGE` поле `details.reason` указывает причину отказа.

- `CODE_MISMATCH` сообщает актуальный остаток попыток в `details.attemptsRemaining`.
  Повторите потерянный запрос с прежним ключом. Для другого кода нужен новый ключ.
- `ATTEMPTS_EXHAUSTED`, `EXPIRED`, `CONSUMED` означают исчерпание попыток, истечение
  или погашение. `STALE` объединяет недействительную версию и неизвестный запрос.

В `details` числовые параметры передаются десятичными строками. Повтор успешной проверки
с исходным ключом получает 409 `MFA_ALREADY_VERIFIED` в пределах срока актуального запроса.
Для получения токенов после потери ответа начните новый вход. Блокировка парольного входа
возвращает 403 `ACCOUNT_LOCKED` с `details.lockedUntil`.

Для выхода передайте WEB_GLOBAL и UUID `Idempotency-Key` в
`DELETE /api/v1/auth/web-sessions/current`. После 204 отозваны текущая веб-сессия,
её дочерние сессии компаний и соответствующие refresh-токены. Другие входы сохраняются.
Повтор с отозванным bearer не проходит аутентификацию.

При выкатке сначала примените миграцию 0026 и обновите auth-service, затем gateway.
Старые погашения без ключа сохраняют ответ 401. При откате приложений добавочный
столбец остаётся совместим со старым кодом.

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

Для выхода требуется mTLS/JWS-разрешение `api-gateway` → `auth-service` на
`ru.taska.b2b.v1.AuthSessionService/RevokeWebSession` с action `revokeWebSession`,
purpose `USER`, `WEB_GLOBAL`, `tenants:select` и `tenantMode=NONE`.

Для доставки требуются два точных mTLS/JWS-разрешения с `SERVICE` и `tenantMode=NONE`.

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
