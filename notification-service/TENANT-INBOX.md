# Native inbox и preferences (TAS-325)

Профиль `tenant-storage` включает изолированное хранилище notification-service.
Публичный контракт — [static OpenAPI gateway](../api-gateway/src/main/resources/static/openapi.yml),
private contracts — [notification-native.proto](../grpc-common-lib/src/main/proto/v1/notification-native.proto)
и [issue-metadata-access.proto](../grpc-common-lib/src/main/proto/v1/issue-metadata-access.proto).
Classic профиль сохраняет прежнюю схему и обработчик; append-only migration 0012
расширяет type constraint новым опубликованным BILLING_NOTICE без изменения существующих строк.

## Публичные операции

`GET /api/v1/notifications`, read-one, read-all и unread count работают для текущих
компании и пользователя. До SQL pagination/count/mark проверяются текущий аккаунт,
членство Root и доступ к проектам. Чужой или скрытый notification ID возвращает 404.
Сохранённые заголовки не обходят отозванный project grant. `tenantId` в ответе
однозначно указывает компанию ссылки; клиент выбирает её перед открытием project/issue.

`GET/PATCH /api/v1/users/me/notification-preferences` хранит независимые
`inAppEnabled` (по умолчанию true), `emailEnabled` (true), `telegramEnabled` (false)
для `(tenant,user)`. Null и неизвестные поля запрещены. Classic worker явно
отклоняет PATCH с `inAppEnabled`, поскольку не хранит такой выбор.

`inAppAvailable`, `emailAvailable`, `telegramNotificationsAvailable` и `policyVersion`
описывают текущие platform switches. Выключение switch не стирает сохранённый выбор,
не скрывает историю и не создаёт backlog при последующем включении. Существующее
`telegramAvailable` описывает доступность bot integration отдельно от ordinary switch.
На classic workers новые availability/version поля отсутствуют; gateway возвращает
`inAppEnabled=true` для прежнего inbox поведения.

Telegram create-link/confirm/disconnect — глобальные account operations с полным
WEB_GLOBAL либо WEB_TENANT session scope. Подтверждение одной binding не включает ordinary Telegram
ни в одной компании. В ответе глобальной операции ordinary preference bits равны false,
поскольку компания не выбрана; сохранённые значения читаются через tenant GET.
Webhook сохраняет проверку secret, private chat, одноразового token hash и update dedup.
Исходный email из user RPC в native режиме игнорируется: текущий контакт читается у auth.

## Приём и назначение сообщений

Все private RPC требуют mTLS, message-bound JWS и current trust/control checks.
Одного поля `producerService` в JSON недостаточно. Дополнительно к общей верификации:

| RPC | SERVICE identity / purpose | Scope |
| --- | --- | --- |
| `NotificationContactService.Read` в auth | Только notification-service / `NOTIFICATION_CONTACT` | Global, ровно `notifications:contact` |
| `ProjectRecipientService.Scope/Check` | notification-service / `membership` (Check также issue-service) | Tenant, memberships:read + profiles:read, до 100 IDs |
| `NotificationIngressService.PublishTenantEvent` | Совпадающие signed identity и producer issue-service/project-service / `NOTIFICATION_INGEST` | Tenant, ровно notifications:publish |
| `PublishAccountEvent` | auth-service / `NOTIFICATION_INGEST` | GLOBAL_USER, ровно notifications:publish |
| `CreateOwnerNotice` | billing-service / `NOTIFICATION_INGEST` | Tenant, ровно notifications:publish |

Root membership-readers включает notification-service; переопределённый оператором allowlist
тоже должен содержать этот явный reader. Trust edges устанавливаются оператором отдельно и ограничивают конкретные RPC,
actions, tenant modes, scopes и service identities. Наличие purpose в allowlist
само по себе не даёт разрешения. Raw broker payload не является SERVICE authority.

Ordinary admission проверяет current project recipients и активность контакта до
сохранения. Локальная транзакция объединяет inbox, независимые channel requests
и processed receipt. Request хранит contact_version и, для Telegram, binding version;
worker TAS-326 обязан сверять их с current destination и подавлять устаревшие назначения,
не перенаправляя старую очередь на новый контакт. Ключ receipt — `(tenant,producer,eventId)`, canonical hash
отличает повтор от изменения envelope/payload. Повтор возвращает frozen counts/time;
изменённый hash даёт ALREADY_EXISTS/IDEMPOTENCY_CONFLICT. Выключенные каналы
не досоздаются повтором после включения. EMAIL/Telegram requests могут существовать
без inbox row, если пользователь выключил только in-app канал.

При назначении, переходе статуса и создании комментария issue-service сохраняет
снимок получателей в своей транзакции. Project-service ставит в очередь событие
добавления участника. Отдельные записи outbox отправляются по `PublishTenantEvent`
и подтверждаются по квитанции с тем же идентификатором. Повтор с неизменным
снимком опирается на дедупликацию notification-service.
Для запуска обработчика в issue-service и project-service оператор задаёт
`taska.tenant-work.outbox.notifications-enabled=true` и передаёт пароль
соответствующей роли `taska_issue_job` или `taska_project_job` через
`taska.tenant-work.outbox.job-password`. Подходят настройки
`/run/identity/application.properties` развёрнутого сервиса. В профиле
с включённой отправкой обычного outbox в Kafka воркер обслуживает оба маршрута.
Записи выключенного маршрута остаются в очереди; повторная проверка отложена
на пять минут, если у включённого маршрута больше нет работы для компании.

Account security хранится отдельно от company inbox. Используются фиксированные
безопасные тексты без токенов, invitation links и event email. Публичный tenant GET
не смешивает global account messages. USER_INVITED явно отклоняется без processed
receipt: private invitation/recovery contract относится к TAS-335/339/327 и TAS-326.

Mandatory owner notice принимает только закрытый purpose PLAN_TERMS/BANK_RENEWAL/
PAYMENT_STATUS и проверяет текущего owner у Root. Один inbox и EMAIL/PENDING
создаются атомарно независимо от ordinary opt-out и switches. Последующий EMAIL
FAILED не удаляет inbox. Бывший owner не видит сохранённое закрытое financial notice
и не получает новое. Повтор уже принятого notice возвращает только frozen receipt.
Бизнес-дата уведомления о новых условиях относится к TAS-483.

Primary reads предшествуют локальным SQL effects. Короткий grant ограничен пятью
секундами и source expiry; проверки после ожидания locks и до завершения SQL
транзакции откатывают effects при истечении. Распределённой транзакции с ACL source
нет: read и будущий dequeue снова проверяют current authority.

## Хранение и rollout

Tenant tables `notifications`, `notification_preferences`, `processed_events`,
`notification_delivery_requests` используют FORCE RLS и app role `taska_notification_app`.
Global tables `account_notification_settings`, `account_notifications`,
`account_processed_events`, `account_message_deliveries`, `telegram_link_requests`,
`telegram_updates` имеют явные account/purpose пути доступа.

Auth append-only migration вводит `users.contact_version`: версия повышается
при изменении email, сброс через обычный UPDATE запрещён триггером. Notification
contact cache принимает только монотонную версию; тот же version с иным email
и более старый snapshot отклоняются. `RpcActorFacts` остаётся без PII.

Для нового native database используются общие
[bootstrap scripts](../common-lib/src/main/resources/db/tenant/bootstrap.psql)
с `service=notification`, отдельная schema `notification_liquibase` и
[native changelog](src/main/resources/db/notification-tenant/changelog.json).
Runtime требует NOINHERIT app role без ownership/эскалаций и включённую RPC security.
Native migration отказывается от любой существующей таблицы в taska; автоматического
удаления или tenant backfill classic данных нет.

Shared rollout остаётся отдельным решением TAS-553. Слияние кода не включает
`tenant-storage` на общем стенде. Native Kafka auto-start и legacy delivery/invitation
schedulers выключены. Dequeue, current destination checks, retries и внешняя отправка описаны в
[Native delivery TAS-326](TENANT-DELIVERY.md). Raw Kafka/DLT не создаёт authority:
повтор производится через signed ingress с исходным envelope. PENDING означает
только durable request, не успешную отправку. Откат runtime сохраняет native БД;
classic runtime нельзя подключать к ней как к прежней схеме.

## Повторяемая проверка

```sh
python3 scripts/harness.py check --module notification-service
python3 scripts/harness/notification_inbox_e2e.py
```

Вторая команда создаёт восемь собственных packaged applications и отдельные
PostgreSQL/mTLS fixtures; finally выполняет signed ownership cleanup. Она проверяет
tenant inbox/preferences/read-all, concurrent dedup/hash conflict, current project
revocation/contact, mandatory owner/email failure, separate account security и global
Telegram binding. Telegram webhook получает собственный fake bot update; SMTP,
Telegram network send, Kafka bridge и общий стенд этим прогоном не проверяются.
Результаты и credentials остаются в ignored target, в Git хранятся только сценарии.
