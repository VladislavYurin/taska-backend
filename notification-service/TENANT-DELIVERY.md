# Native delivery (TAS-326)

Профиль `tenant-storage` дополняет [admission/inbox TAS-325](TENANT-INBOX.md).
Внешний контракт REST не меняется. Private RPC —
[notification-native.proto](../grpc-common-lib/src/main/proto/v1/notification-native.proto).

## Очереди и состояния

`notification_delivery_requests` остаётся canonical tenant channel queue вместо второй
копии `notification_deliveries`. Append-only native migration 0002 добавляет lease и
attempt metadata. Backfill accepted_at существующих ACCEPTED rows выполняется с временной
migrator-only policy внутри одной Liquibase transaction; FORCE RLS не выключается, policy
удаляется до commit. Runtime role не получает migrator membership или новый policy access. `invitation_email_deliveries` и `email_delivery_attempts` защищены FORCE
RLS. Account security/control находятся в `account_message_deliveries`, private account
commands — отдельно в `account_private_deliveries`.

Claim ограничен 10 записями за очередь и компанию, использует SKIP LOCKED и двухминутный
lease. Каждый reclaim повышает `lease_epoch`. Acceptance/completion требуют текущие
id/tenant/epoch/state, непросроченный lease и короткий current authority grant.
Network send выполняется вне SQL transactions. Stale completion ничего не меняет.
[Диспетчер TAS-489](../docs/b2b/tenant-work.md) даёт ход максимум четырём разрешённым
компаниям за цикл. Он использует аренду 60 секунд с продлением через 20 секунд.
Обычное или частное письмо компании после десятой технической ошибки получает
FAILED с ATTEMPTS_EXHAUSTED. Задержка случайна в пределах растущего окна от 1 до 300 секунд.
Отдельные глобальные сообщения используют прежние восемь попыток и интервал от 30 секунд до часа.
В SQL сохраняются только закрытые error codes, без exception text, email и SMTP body.

PENDING означает durable request. Перед первым ordinary acceptance проверяются
current switches и per-tenant preferences; preference lock и destination version fence
находятся в одной acceptance transaction. ACCEPTED фиксирует конкретную операцию:
ordinary switch off не отменяет её retry. Membership/project ACL либо current owner,
контакт и Telegram binding version проверяются на каждой попытке. Изменённый адрес
или binding не становится новым назначением старой очереди; доступ отозван — CANCELLED.
Dependency failure даёт retry без send. Mandatory email не зависит от ordinary flags;
его retry не создаёт новый inbox. Former owner получает CANCELLED; создание актуального
notice для нового owner остаётся обязанностью billing producer и следующих billing задач.

EMAIL и TELEGRAM завершаются независимо. Global Bot API throttle использует явный
platform budget, не tenant fallback. Ожидание Bot API capacity сохраняет accepted operation
и не расходует бюджет transport attempts; provider retry-after сохраняется в platform throttle. Control replies не используют ordinary switches.
В Telegram уведомления о событиях компании содержат tenant ID. В письмах SMTP
идентификатор компании не показывается. Для подготовки сообщения не загружаются
данные issue и скрытый inbox. Для безопасности аккаунта используется отдельный текст.

SMTP/Telegram имеют bounded network timeout. SMTP Message-ID стабилен по delivery UUID.
Перед сетевой отправкой письма компании сохраняется sending_at. Явный ответ SMTP 4xx
разрешает повтор с прежним ID, 5xx завершает операцию отказом. При неизвестном результате
(сбой процесса или потеря ответа) автоматическая отправка останавливается. Оператор сверяет
ACCEPTED с заполненным sending_at и истекшим lease_until по Message-ID. Срок приглашения
ограничивает его действие и в этом состоянии. Для Telegram и глобальных сообщений сохраняется
прежний риск повтора при падении до подтверждения. Создание inbox/request не подтверждает доставку.

## Identity и запуск

Каждый private RPC требует mTLS/message-bound JWS и current managed trust edge:

| Method | Identity / purpose | Scope/action |
| --- | --- | --- |
| RunTenant | notification-service / NOTIFICATION_DELIVERY | Tenant, ровно notifications:deliver, runTenantNotificationDelivery |
| RunAccount | notification-service / NOTIFICATION_DELIVERY | Global, ровно notifications:deliver, runAccountNotificationDelivery |
| EnqueueTenantPrivate | tenant-service / NOTIFICATION_INGEST | Tenant, ровно notifications:publish, enqueueTenantPrivateDelivery |
| EnqueueAccountPrivate | auth-service / NOTIFICATION_INGEST | Global, ровно notifications:publish, enqueueAccountPrivateDelivery |
| ReadTenantInvitationDelivery | tenant-service / NOTIFICATION_INGEST | Тот же tenant, ровно notifications:receipt, readTenantInvitationDelivery |
| PrivateDeliverySourceService.Prepare на producer | notification-service / NOTIFICATION_DELIVERY | Тот же tenant либо global, ровно notifications:prepare, preparePrivateNotificationDelivery |

Worker не использует пользовательский assertion из исходного события. Scheduler получает
свежий managed SERVICE context для каждого scope. Он включается явным
`notification.native-delivery.scheduler-enabled=true`. Готовая работа компаний определяется
по транзакционным сигналам `EMAIL`. За проход планировщик берёт до четырёх аренд и
обрабатывает каждую с отдельным контекстом компании. Отдельный проход аккаунтов
имеет явный глобальный purpose.
Poll interval — `notification.native-delivery.poll-interval`, default1s.
Native raw Kafka auto-start остаётся выключенным. Подпись producer в ingress — источник
полномочия; JSON producerService и raw DLT не заменяют её. Replay использует исходные
tenant/eventId через тот же signed ingress; receipt/hash conflict правила TAS-325 сохраняются.

## Private producer contract

Enqueue содержит только eventId, identityId приглашения/challenge, opaque UUID `secretRef`,
purpose и expiry (в будущем, не более30 дней). Ключ включает tenant/producer/event/purpose/
identity; идентичный повтор возвращает frozen receipt, изменённый payload даёт конфликт.
Одинаковый email в разных компаниях не объединяет invitations. Токен/email не кладутся в
общий domain event, receipt или delivery queue.

Допустимые tenant purposes: TENANT_INVITATION, OWNER_CONFIRMATION. Global purposes:
ACCOUNT_RECOVERY, ACCOUNT_CONFIRMATION, ADMIN_LOGIN. Перед каждой отправкой worker вызывает
producer Prepare: producer обязан проверить exact SERVICE identity/purpose/scope,
current owned invitation/challenge, recipient/contact, membership/lifecycle/owner где применимо,
one-time состояние и TTL. Prepare не погашает invitation/challenge: SMTP retry должен снова
получать ту же действительную операцию, а погашение выполняет пользовательский confirm. Он возвращает те же delivery/event/identity/handle/purpose/tenant,
active, expiry и короткий validUntil <=5 секунд, затем email и secret только по private RPC.
Несовпадение любого identity field закрывает отправку. active=false/expiry терминальны.
Private secret держится только в памяти transport и не попадает в logs/SQL/errors.

В TAS-335 tenant-service атомарно записывает приглашение, резерв и событие доставки.
`Prepare` после проверки текущего приглашения и отправителя восстанавливает токен по
`TENANT_INVITATION_SECRET`. Ключ хранится в хранилище секретов и совпадает на всех репликах
tenant-service. Для получения действующих токенов до их истечения используется тот же ключ.
Для каждого события RPC `ReadTenantInvitationDelivery` выдаёт состояние и дату фактической
отправки. В квитанции доступны только метаданные доставки.

Отзыв и повторная отправка относятся к TAS-339. Восстановление пароля TAS-327 и
[вход администратора TAS-328](../auth-service/ADMIN-EMAIL-MFA.md) используют общий `Prepare`
в auth-service. Если источник недоступен, worker повторяет попытку в установленных
пределах. Отправка требует действительного ответа `Prepare`. PostgreSQL-тесты очереди
используют тестовый источник, а сквозные сценарии проверяют доставку через mTLS/JWS.

## Проверки и rollout

```sh
python3 scripts/harness.py check --module notification-service
python3 scripts/harness/notification_delivery_e2e.py
```

Integration tests используют настоящую PostgreSQL/FORCE RLS и fake source/transport:
A/B invitations, concurrent claim/reclaim, stale completion, TTL, source identity conflict,
contact/owner/project revoke, accepted-before-off, budgets и независимость каналов.
Owned E2E поднимает собранные приложения с mTLS/current primaries и собственный fake SMTP;
проверяет retry со стабильным Message-ID, отсутствие повторного inbox, current ACL перед send
и неверный worker purpose. SMTP receiver возвращает только IDs/counts, без addresses/body.
Telegram network и реальный private producer flow здесь не проверяются.

Shared native rollout TAS-553 остаётся открытым. Merge в develop сам по себе не включает
native profile/scheduler или trust edges на общем стенде. Classic схема/доставка сохраняются.
Rollback выключает native scheduler и сохраняет БД/receipts; подключать classic к native БД нельзя.

## Регистрация без компании (TAS-601)

При включённых веб-сессиях auth-service пишет в той же транзакции хеш и назначение
в taska.signup_mail. Для ACTIVE и LOCKED назначение не содержит ссылку активации.
BLOCKED не получает письмо. Для повторной отправки действуют обычные ограничения signup.
После паузы новая выдача отзывает предыдущий токен. Истёкшие назначения очищает auth.

Сначала обновите notification-service, затем auth-service. Закрытое поле
`PreparedPrivateDelivery.confirmation_kind` различает SIGNUP, INVITATION и EXISTING_ACCOUNT.
Для ACCOUNT_CONFIRMATION нужны действующий ключ taska.b2b.account-security, рёбра
EnqueueAccountPrivate и Prepare, включённый планировщик notification и HTTPS-адрес
`notification.native-delivery.invitation-join-url`. Его origin определяет корень UI для
активации. Письмо использует шаблоны HTML и текста. Адрес и секрет получает только
SMTP worker по закрытому RPC после проверки версии и срока. Устаревший ответ подавляется.
Не удаляйте старый ключ до истечения его назначений. При откате сохраните миграцию,
остановите выпуск новых подтверждений и дождитесь обработки очереди. Старые события
Kafka не переигрывайте, запросите новое письмо.

## Оформление SMTP в режиме компаний (TAS-603)

Всем исходящим сообщениям SMTP нужны text/plain и text/html. Фабрика
`EmailMessageFactory` использует общие фрагменты Taska, акцент и цвета текста
из конфигурации сервера. Для регистрации, повторного приглашения в аккаунт и
уже зарегистрированного адреса остаются шаблоны TAS-601. Остальным письмам
служат `native.txt` и `native.html`.

| Сценарий | Содержание |
| --- | --- |
| Вход администратора, подтверждение адреса администратора, новый email, действие владельца, удаление аккаунта или компании | Один копируемый код и исходный срок UTC |
| Восстановление пароля | Проверенная ссылка и срок. Для источника без ссылки сохраняется подтверждение кодом |
| Приглашение в компанию | Имя из приватного источника, кнопка принятия, запасная ссылка и срок |
| Прежний адрес после смены почты | Уведомление без нового адреса, кода и ссылки |
| Пароль изменён, безопасность, финансы, обычные события | Информационная карточка без приватных действий |

Срок действия кода или ссылки указывается в UTC с точностью до секунды.
В скрытом заголовке HTML нет кода и одноразового адреса. В первых 160 символах
текстовой части и видимого текста HTML после свёртывания пробелов их тоже нет.
Длину предпросмотра выбирает почтовый клиент. Более длинный фрагмент может
содержать код или ссылку.

Имя компании доступно в ответе источника приглашения. Когда источник
не передаёт имя, карточка обходится без идентификатора компании. Не добавлять
имя в очередь и не использовать UUID как подпись. Контекст Thymeleaf создаётся
заново на каждую отправку после проверки доступа. В журнал и в таблицы попыток
не пишутся содержимое письма, код или адрес. Telegram использует отдельный текст.

`NativeEmailTest` проверяет итоговые MIME-части, экранирование, параллельные
отправки и Message-ID. Сценарии в `scripts/harness` проверяют доставку
на изолированном SMTP, включая повторную отправку после временного отказа.

### Название продукта в письмах

Задайте `NOTIFICATION_BRAND_PRODUCT_NAME` для notification-service и пересоздайте
его контейнер с обновлённым окружением. Свойство Spring — `notification.brand.product-name`.
По умолчанию и при пустом значении используется Taska. Например, значение
`Acme` даёт название `Acme Admin` в письме входа. Для native переменная передаётся
через Compose, для classic доступна через env-файл сервиса. Пересборка шаблонов
не требуется. Переносы строк и другие управляющие символы недопустимы.

Значение не меняет `NOTIFICATION_BRAND_WORKSPACE_NAME`, реальные имена компаний,
адрес отправителя, домены ссылок, идентификаторы доставки, Telegram или интерфейс.


### Обычные уведомления о задачах и проектах

Письмо и Telegram описывают действие по-английски. Ключ задачи отображается в
in-app уведомлении после проверки доступа. Внешнему каналу передаётся только тип
действия, чтобы превью сообщения не раскрывало ключ задачи, название или комментарий.
