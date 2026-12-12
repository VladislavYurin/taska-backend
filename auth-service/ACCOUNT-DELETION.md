# Удаление глобального аккаунта — TAS-461

Канонический [REST](../api-gateway/src/main/resources/static/openapi.yml) и
внутренний [protobuf](../grpc-common-lib/src/main/proto/v1/account-deletion.proto).

| Операция | REST | Успех |
|---|---|---|
| getAccountDeletionPrerequisites | GET /api/v1/account/deletion-prerequisites | 200 |
| createAccountDeletionChallenge | POST /api/v1/account/deletion-challenges | 201 |
| deleteAccount | POST /api/v1/account/deletion | 202 |

Все операции требуют собственный WEB_GLOBAL/WEB_TENANT bearer. Gateway передаёт
его только в закрытом service-signed RPC к auth, который самостоятельно проверяет
текущую сессию. PAT/OAuth не дают self-service удаления. HTTP не принимает чужой
actor/userId или внутренний context. Ответы имеют Cache-Control: no-store.

Prerequisites учитывают весь registry и все членства: полные decimal counts,
образцы до 1000 ID/имён и hasMore. Сначала ownership: PROVISIONING,
AWAITING_PAYMENT, ACTIVE, AUTO_CLOSED и DELETING блокируют. Согласно TAS-557,
DELETING ждёт DELETED после cleanup; OWNER_CANCELLED/DELETED не блокируют.
Затем проверяется последний ACTIVE TENANT_ADMIN с исключением закрытых
offboarding. Чужие pause/platform block/dispute не блокируют личную операцию.
Пустой аккаунт получает 200 с нулевыми counts. channels содержит verified EMAIL
и доступную прежнюю глобальную TELEGRAM binding. Без привязки Telegram start
даёт 409 INVALID_STATE без email fallback.

DELETE_ACCOUNT — отдельный purpose с account/auth/contact/password и destination
versions. Код: 8 цифр, 10 минут, 5 ошибочных попыток. Start: не чаще 60 секунд,
5/min/IP, 10/hour/account; новый challenge отменяет прежний. Код хранится как
keyed proof и восстанавливается только в памяти private source; outbox содержит
opaque references. Ошибочный код — 400 VALIDATION_FAILED с violations.code;
пятая ошибка/expiry — 422 CONFIRMATION_EXPIRED; чужой/использованный/заменённый
challenge — 404. Повтор ошибочного code с тем же key/body не расходует попытку.
Для POST обязателен UUID Idempotency-Key.

Auth атомарно потребляет код и создаёт account_deletion_operations/ACCEPTED.
Вне auth-транзакции tenant-service сохраняет account_offboarding fence после
полного recheck. Writers создания компании, членств и передачи ownership берут
user guards в UUID-порядке до tenant locks. Surviving admin count исключает
закрытые offboarding и target; повтор close также проверяет весь набор.

Перед tombstone auth перепроверяет текущую сессию/версии. Telegram primary lease
не превышает 5 секунд: если он истёк в ожидании user lock, транзакция откатывается,
binding перечитывается вне SQL. Один commit сохраняет users.account_deleted_at,
BLOCKED, auth_version++, отзыв web/tenant/refresh сессий и access_closed_at.
DB guard запрещает снимать tombstone или активировать такой аккаунт через unblock.

Сохраняются membership_snapshot_version и steps; отмена guard сохраняет монотонные
fence/version, старый release не открывает следующую операцию. После закрытия
доступа internal state — REMOVING_MEMBERSHIPS.

202 возвращается только после commit. Публичный RUNNING означает закрытый доступ и ещё
незавершённую физическую очистку TAS-494/496/520. Durable operation/fence — точка
передачи работы. Данные действующих компаний не удаляются этой командой.
D253: активные копии ≤30 дней, backups ≤35 дней от capture; финансовые архивы и
legal holds имеют отдельные правила. Операторские документы — TAS-482,
rollout общего стенда — TAS-553. Ответ не подтверждает физическое стирание.

После отсутствия ответа или 408/5xx/504 клиент повторяет **исходный bearer/body**
с прежним либо новым ключом. До 24 часов exact hash/HMAC ранее проверенного
запроса возвращает/продолжает ту же операцию после отзыва сессии, не ослабляя
обычный credential resolver. До intent изменённый неверный body с прежним
ключом получает 409 IDEMPOTENCY_CONFLICT; после intent действует ACCOUNT_DELETING, как описано ниже.
Неопределённый ответ другого сервиса оставляет ACCEPTED без слепого TTL release.
Известный отказ до tombstone сохраняет failureCode и снимает только собственный
fence. Фоновое восстановление продолжает ACCEPTED и незавершённый release FAILED.

Нужны native sessions, внешний AccountSecurityKeys key ring и managed mTLS/JWS.
ACCOUNT_SECURITY edges: api-gateway→auth (read/write), auth→tenant (offboard),
auth→notification (channels), auth→auth (dispatch). Private доставка использует
прежние NOTIFICATION_INGEST/NOTIFICATION_DELIVERY edges. Опция
taska.b2b.account-security.dispatch-enabled включает dispatch/recovery.
Worker сверяет source, binding/bot version перед send и сохраняет общий Telegram
rate limit. Ordinary opt-out не блокирует private code; смена/отвязка отменяет
старое назначение без fallback. Код, bearer и raw destination не журналируются.

[Матрица](../docs/agents/verification.md) выбирает module checks и явные IT.
AccountDeletionStoreIntegrationTest покрывает PostgreSQL transitions/receipts/
rollback/recovery/retention. TenantMembershipIntegrationTest — полный набор,
RLS и admin races; прежние registry/ownership tests проверяют writers.
NativeDeliveryIntegrationTest использует PostgreSQL и fake transport для Telegram.
HTTP/RPC tests проверяют authority, shape и ошибки, включая mutation deadline 504.

Owned E2E: `python3 scripts/harness/account_deletion_e2e.py` — REST→signed mTLS→
auth/tenant PostgreSQL→private SMTP, concurrent retry, access closure и сохранность
данных компаний. Унаследованы email-change/recovery/notification/plan-terms
регрессии. Для отдельной проверки удаления используется
`python3 scripts/harness/account_deletion_e2e.py --focused`. Контейнеры и фикстуры
принадлежат прогону, cleanup проверяется отдельно.
Runner не доказывает внешнюю доставку Telegram или физическую очистку.

TAS-560: `policyReady` вычисляет auth по ключам, включённому dispatch и конфигурации
доступного канала. В `channels` входят только привязанные каналы, готовые по текущей
политике. Notification сообщает готовность SMTP host/from или включённого
Telegram transport; это не health check внешнего провайдера. Без настройки выбранного
канала новые команды дают `503 POLICY_NOT_CONFIGURED`, `outcome=NOT_APPLIED` до записи.
Любой 503 удаления содержит `outcome`; неоднозначные записи/принятый intent — `UNKNOWN`.
Временно отключённый dispatch не мешает вернуть уже принятую операцию по точному proof.
Telegram channels/challenge не содержат локализованного placeholder и maskedDestination.
До завершения PROVISIONING resolutions пусты; CANCEL_CREATION допустим только для
неоплаченного PAID AWAITING_PAYMENT/AUTO_CLOSED. Новая миграция 0021 сохраняет данные.
После intent изменённый код с исходным bearer или другой проверенный bearer владельца
даёт `409 ACCOUNT_DELETING`; чужой/непроверяемый bearer — 404, после proof TTL — 404.
Точный frozen proof по-прежнему возвращает исходную операцию. Изменённый неверный
запрос до intent с тем же idempotency key сохраняет `IDEMPOTENCY_CONFLICT`.

## Возобновление после закрытия входа (TAS-494)

Auth одновременно с tombstone отзывает grants, PAT, восстановление и смену почты.
Периодический обработчик и внутренний RunOutbox продолжают REMOVING_MEMBERSHIPS.
Условия запуска включают BLOCKED, совпадающий access_closed_at и закрытый доступ.
Повтор безопасен после истечения аренды, в том числе для уже принятых операций.
Одна выборка включает до восьми аккаунтов, за один проход по аккаунту обрабатываются
до восьми подтверждений от issue-service.

Сначала применить миграцию tenant 0028 и обновить принимающие сервисы. В managed
trust необходимы отдельные права для auth-service с SERVICE, ACCOUNT_SECURITY
и account-security:offboard.

| Получатель | RPC | Action | Компания |
|---|---|---|---|
| tenant-service | AccountOffboardingService/AdvanceCleanup | advanceAccountCleanup | NONE |
| issue-service | AssignmentCleanupService/ClearAssignments | clearAccountAssignments | BOUND |

Tenant проверяет совпадение пользователя и операции закрытия. Под блокировкой
компании он закрывает членство и отправленные приглашения, пересчитывает места
и записывает событие. Пауза, блокировка и спор не мешают снятию прав.
Указатель на следующую компанию сдвигается после успешного ответа issue-service.
Условие UPDATE сверяет компанию и прежнего исполнителя. После потери ответа
безопасно повторить тот же шаг. Тексты и прежние события не перезаписываются.

Для FREE используется MINIMIZE_ACCOUNT по решению ES_V1. Действующие привязки
компаний и HMAC-маркеры сохраняются, ссылка на аккаунт удаляется. При наличии
маркеров необходимы настроенные IdentityAuthority и HmacAuthority. Без них
очистка остаётся в ожидании, пропускать шаг или заменять HMAC открытым хешем
нельзя. Незавершённые расчёты PREPARED восстанавливает владелец billing.
После обработки tenant фиксирует COMPLETED, а auth переходит к ANONYMIZING
и ожидает отдельной политики хранения TAS-520. Состояние операции не подтверждает
удаление внешних копий. Срок для активных данных составляет до 30 дней, для
резервных копий до 35 дней от создания. Финансовые записи и legal holds учитываются
отдельно.

## Удаление по решению администратора (TAS-487)

Миграция auth 0032 отделяет административное основание от OTP. Рабочий процесс
очистки остаётся общим. Нужен подписанный вызов gateway → auth
`ru.taska.b2b.v1.AdminUserManagementService/AdminDeleteAccount` с действием
adminDeleteAccount, без tenant, с теми же правами, что у changeGlobalAccount.
Глобальная веб-сессия требует MFA. Для интеграции требуется TAS-499.

Перед вызовом `POST /api/v1/admin/accounts/{userId}/deletion` оператор читает
версию через getGlobalAccount. Обязательны согласованные If-Match и
expectedAccountVersion, UUID Idempotency-Key, причина и confirmed=true.
Отдельный журнал хранит actor, credential, цель, обоснование и отпечаток команды.
Регистрация в общей операции и закрытие входа происходят в одной транзакции.
Владение компанией требует передачи, последний администратор требует замены.
Повтор проверяет актуальные права и не создаёт вторую операцию. Для подтверждённой
операции сохранён ID, состояние читается заново.

Операторское решение не применяется в фоне по устаревшим полномочиям. Незавершённое
намерение старше двух минут отменяется с освобождением только его собственного
запрета на новые членства. После неопределённого ответа повторить исходный запрос
с тем же ключом. Статус 202 не означает физического удаления данных.
