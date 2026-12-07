# Глобальное восстановление пароля

TAS-327 добавляет `requestPasswordRecovery` и `completePasswordRecovery` в
[публичный OpenAPI](../api-gateway/src/main/resources/static/openapi.yml) и
[внутренний RPC](../grpc-common-lib/src/main/proto/v1/password-recovery.proto).
Операции не требуют выбранной компании или действующей web session. Права
TENANT_ADMIN не позволяют выбирать чужую identity: complete требует её proof.

## Поведение

- Start: canonical UUID `Idempotency-Key`, strict JSON `{email}`; одинаковые
  `202 {accepted:true,retryAfterSeconds:60}` для неизвестного, BLOCKED, INVITED
  и допустимого аккаунта. Лимит IP 10/minute возвращает 429 независимо от
  наличия аккаунта; email suppression 3/hour также учитывает неизвестные адреса.
  Повтор того же key/email возвращает receipt без нового письма и списания лимита.
- Complete: `{token,newPassword}`; proof ACCOUNT_RECOVERY действует 30 минут.
  Отдельный IP limit 30/minute также учитывает invalid proofs и replay; после
  превышения возвращается429. IP передаёт только authenticated gateway, не JSON клиента.
  Отдельные таблицы не позволяют использовать invitation token как recovery.
  Неверный, истёкший, использованный или отозванный proof даёт одинаковый
  `422 CONFIRMATION_EXPIRED`. Пароль проверяется действующим PasswordValidator:
  configurable min/max, default8/128 code points, upper/digit/special и72 UTF-8 bytes
  BCrypt. Существующий PASSWORD сохраняет свой BCRYPT/ARGON2 алгоритм; первый
  пароль использует текущий BCRYPT default. Другие flows сохраняют общую политику.
- Атомарный commit устанавливает PASSWORD credential (включая первый пароль
  provider-only аккаунта), увеличивает auth_version, отзывает web/tenant/refresh
  и остальные recovery proofs, снимает временный PASSWORD lock и создаёт security
  outbox. Memberships, роли, profile_version и другие identity не меняются.
  BLOCKED не разблокируется. Ответ204 не содержит session и не заменяет MFA.
- Потерянный ответ: тот же token/key/body в течение24h →204 без нового эффекта;
  другое тело под тем же key →409 IDEMPOTENCY_CONFLICT; другой key с потраченным
  token →422. Receipts хранят keyed digests, не пароль или raw proof.
- Classic JWT получает password_version; токены без claim относятся к generation1.
  После reset primary отвергает старые access и refresh. Отдельная password_version
  сохраняет прежний classic JWT контракт после административной разблокировки;
  native session/proof используют общий auth_version. Password verification
  выполняется перед короткой SQL transaction; success/failure перечитывают
  current account/credential под account lock, не сохраняют старый hash.
  Native issuance сравнивает generation проверенного PASSWORD proof под lock.
  Web/tenant issuance, rotation и revoke используют общий порядок account→session.
- Own GetMe в native web session обогащается optional nullable `passwordSet` из
  отдельного actor-bound RPC без target selector. Ошибка чтения означает unknown
  (`null`), а не false. Directory и RpcActorFacts credential state не содержат.

## Private delivery и конфигурация

Recovery доступен при `taska.b2b.sessions.enabled=true` и корректной выделенной
key ring. Пустая конфигурация не ломает существующие session-only deployments,
но start/complete одинаково возвращают503 для всех адресов. Неверная непустая
конфигурация закрывает запуск, без fallback на JWT/RPC/session keys.

| Property | Значение |
|---|---|
| `taska.b2b.recovery.keys` | Внешний secret: comma-separated `keyId:base64`, каждый key ровно32 bytes; IDs `[A-Za-z0-9_-]{1,32}` |
| `taska.b2b.recovery.active-key` | ID текущего signing key |
| `taska.b2b.recovery.reset-url` | Default `https://taska.ozero.dev/reset-password`; HTTPS, без userinfo/query/fragment. Localhost HTTP допускается source config для собственных fixtures, production sender принимает HTTPS |
| `taska.b2b.recovery.dispatch-enabled` | Default false; явное включение local outbox dispatcher после настройки trust/mail |
| `taska.b2b.recovery.dispatch-delay` | Default30000 ms, batch≤10, lease60s, CAS по lease UUID, bounded backoff5..300s |
| `taska.b2b.recovery.cleanup-delay` | Default3600000 ms, bounded deletion по1000 rows |

Raw token детерминированно воспроизводится HMAC только для private Prepare.
SQL хранит SHA-256 token, key ID, account/contact versions и TTL; outbox содержит
opaque secretRef/eventId. При rotation сохраняйте old keys до drain и истечения
последних token/24h receipts. Удалённый key закрывает подготовку/replay, не выдаёт
новый secret. Proof/current contact/versions/status/used проверяются заново при
Prepare; отозванный source возвращает active=false. Адрес не перенаправляется
на новый контакт. Ссылка не попадает в public response, audit, logs или queue.

[Delivery TAS-326](../notification-service/TENANT-DELIVERY.md) получает private
ACCOUNT_RECOVERY отдельно от ordinary notifications. Security event
`UserPasswordChanged`, schema2/GLOBAL_USER, содержит только IDs/version и создаёт
`USER_PASSWORD_CHANGED` account notice; ordinary flags не подавляют его.
SMTP может повторить одно письмо после crash; admission и Message-ID стабильны.
Outbox сохраняет event JSON между retries и не вызывает network внутри SQL tx.

Managed trust должен явно разрешать следующие exact edges, без wildcard:

| Caller → audience | RPC / action | Purpose / scope |
|---|---|---|
| api-gateway → auth-service | RequestPasswordRecovery / requestPasswordRecovery | ACCOUNT_RECOVERY / recovery:request; SERVICE, GLOBAL, mutation |
| api-gateway → auth-service | CompletePasswordRecovery / completePasswordRecovery | ACCOUNT_RECOVERY / recovery:complete; SERVICE, GLOBAL, mutation |
| api-gateway → auth-service | GetMyPasswordState / getMyPasswordState | USER WEB_GLOBAL/account:read либо WEB_TENANT/read, current actor |
| auth-service → notification-service | EnqueueAccountPrivate / enqueueAccountPrivateDelivery | NOTIFICATION_INGEST / notifications:publish; SERVICE, GLOBAL |
| auth-service → notification-service | PublishAccountEvent / publishAccountNotificationEvent | NOTIFICATION_INGEST / notifications:publish; SERVICE, GLOBAL |
| notification-service → auth-service | PrivateDeliverySourceService/Prepare / preparePrivateNotificationDelivery | NOTIFICATION_DELIVERY / notifications:prepare; SERVICE, GLOBAL |
| auth-service → auth-service | RunOutbox / runPasswordRecoveryOutbox | ACCOUNT_RECOVERY / recovery:dispatch; SERVICE, GLOBAL, owned/manual diagnostics |

Source audience port: `taska.domain.notification-service.port` (default9095),
с соответствующими managed mTLS certificates и подписанным body. Добавление
purpose в enum не создаёт trust edge. Own state использует registry interceptor;
второй custom interceptor не проверяет ту же assertion повторно. Legacy client
делегирует полный набор scopes проверенной web-сессии: для own state/profile
read edges разрешите session scopes `account:read,account:write` (WEB_GLOBAL)
и `read,write` (WEB_TENANT), сохраняя exact RPC/action/kind и tenant mode.
Чтение требует соответствующего read scope; write scope не даёт выбора чужой identity.

Receipts удаляются после24h. Tokens/private outbox удаляются не раньше чем через
сутки после token expiry; это позднее последнего complete receipt. Expired
security outbox сохраняется ещё30 суток. Это техническая retention, не ledger.

## Проверки и rollout

`auth-service.verify`, `api-gateway.verify`, `notification-service.verify`,
`grpc-common-lib.verify` и downstream compile по harness. Реальные PG tests:
`PasswordRecoveryStoreIntegrationTest`, `WebSessionStoreIntegrationTest`,
`RefreshTokenServiceIntegrationConcurrentTest`, `AuthServiceImplIntegrationTest`;
handler boundary и HTTP tests отдельно проверяют trust/strict shape/status.
[Сценарии](../docs/testing/backend-e2e-scenarios.md) и owned local runner:
`python3 scripts/harness/password_recovery_e2e.py` (сначала `--help`). Mailbox
memory-only и требует nonce; статистика SMTP не раскрывает адреса или body.
Результаты/секреты/фикстуры хранятся вне Git; cleanup удаляет owned containers.

Миграции append-only: auth0019, classic notification0013; native notification
schema TAS-326 не переписывается. Раскатка требует согласованного native окружения,
keys/trust/mail и предварительной миграции. До включения recovery обновите все
auth-service validators до проверки `password_version`: старый binary не умеет
отзывать classic access JWT по этой generation. Откат после первого reset должен
сохранять эту проверку; откат на более ранний binary допустим только после
истечения максимального TTL ранее выданных classic JWT либо по отдельному
операционному плану смены их signing key. Иначе ещё не истёкший старый JWT может
снова пройти проверку. Rollback не восстанавливает отозванные native/refresh
сессии или consumed proofs; сохраняйте receipts/key ring до TTL. Shared rollout
TAS-553 остаётся отдельным решением, TAS-328 обеспечивает native login/MFA,
TAS-479 — email change, TAS-481 — MFA recovery.
