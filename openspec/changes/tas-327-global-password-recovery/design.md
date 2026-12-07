# Design

## Context

См. proposal.md. TAS-326 уже содержит source-bound private queue и Prepare contract. Auth owns global users/credentials/invite tokens, web/tenant/refresh registries и signup_rate_limits. WebSessionStore уже не выдаёт GLOBAL_ADMIN PASSWORD/SOCIAL session до TAS-328. Classic JWT пока не содержит password_version, поэтому одного отзыва refresh недостаточно. Действующая политика PasswordValidator default8/upper/digit/special и72 UTF-8 bytes BCrypt отличается от planned min12; сохраняем общий runtime validator и синхронизируем только соответствующие blueprint описания.

## Goals / Non-Goals

Goals: два public REST endpoints, global limited proof, exactly-once durable credential transition, safe anonymous response, owned password state, source-bound email и security notice. Non-goals: email change, административное управление credentials, выдача full session после reset, MFA enrollment/recovery, shared rollout/account cleanup.

## Decisions

- Отдельные global recovery tokens/receipts/private outbox в append-only auth migration. Invitation table не используется как recovery capability: legacy activation не сможет принять новый proof. Public start receipts и IP/email buckets содержат только purpose-bound digests, не raw email/IP/token/password.
- Recovery URL имеет отдельный валидируемый server config, default https://taska.ozero.dev/reset-password; HTTPS (localhost HTTP только для owned fixtures), no userinfo/fragment/preset token. Private Prepared delivery аддитивно поддерживает action URL для ACCOUNT_RECOVERY; public ack никогда не содержит ссылку.
- Token воспроизводится HMAC от frozen opaque/account/contact/version/expiry с отдельным external key; БД хранит только SHA-256 token и key ID. Key ring сохраняет старые keys до истечения tokens/receipts; отсутствие key закрывает операцию, не включает fallback. Пустая конфигурация не ломает существующие session-only deployments: recovery uniform unavailable до настройки. Не переиспользуем JWT/RPC/refresh keys.
- Request: strict shape/idempotency, IP admission, email bucket, current ACTIVE/LOCKED account, frozen token/outbox/ack в одной local transaction. Unknown/BLOCKED/INVITED адрес возвращает тот же ack без секретов. Каждое actual retry outbox использует исходный eventId/handle; network вне SQL transaction.
- Complete: independent authenticated gateway IP limit30/minute (включая invalid/replay), token digest lookup и receipt preflight в короткой transaction под key advisory lock (иначе commit между чтениями мог дать ложный422 для того же key), общая password validation/hash вне SQL locks; затем единый порядок lock account→token и повторная проверка версии/contact/TTL/used. Frozen receipt проверяется ещё раз для concurrent replay; UPDATE PASSWORD, auth_version++ и password_version++, revoke web/tenant/refresh/recovery, clear temporary PASSWORD lock и безопасный outbox event атомарны. Новая full session не создаётся. Старые classic JWT без version считаются generation1; classic issuance включает current password_version, verification сверяет primary; административная разблокировка сохраняет прежний classic контракт, native session/proof продолжают использовать auth_version. Это закрывает старые access после reset без отдельного default tenant.
- Password login и refresh сериализуются с reset по users row lock; код не сохраняет устаревший Credential после проверки пароля. Native issuance получает generation проверенного PASSWORD proof и сравнивает её под тем же account lock перед созданием session; несовпадение закрывает вход. Ошибочная попытка не восстанавливает старый hash.
- Новое PASSWORD_CHANGED security event содержит только IDs/version, native account notification использует фиксированный текст. Обязательное security delivery не зависит от ordinary flags. Private source router допускает только notification-service/NOTIFICATION_DELIVERY и текущий собственный recovery handle; существующие purpose не расширяются.
- Recovery сохраняет существующий BCRYPT/ARGON2 KDF; provider-only первый пароль использует текущий BCRYPT default. Дорогой hash выполняется вне SQL locks на boundedElastic.
- Собственный passwordSet читается отдельным actor-bound RPC без target user ID; password/hash не входит в RpcActorFacts. GetMe обогащается optional marker только для собственного подтверждённого actor, directory не меняется. Неизвестный state не выдаётся за false. Отдельная name-only profile_version не меняется.
- Gateway использует existing TenantRestInput для bounded strict JSON и canonical idempotency key, SignupClientAddress для trusted proxy/IP и новый signed SERVICE purpose ACCOUNT_RECOVERY для anonymous mutations. Global command не наследует выбранный tenant или роль клиента. Own password state сохраняет обычный scoped read contract.

## Risks / Trade-offs

- Email at-least-once при crash → стабильные event/delivery IDs и receipt/dedup; повтор не создаёт новый reset.
- Sender key rotation → key IDs и сохранение old keys до drain; отсутствующий key не разрешает отправку/мутацию.
- SMTP/primary outage → durable retry и safe error codes, без raw secret и ложного delivered.
- Старый access JWT без generation → baseline1 совместимость; после password_version++ старый token отвергается, новый login получает current version.

## Migration Plan

Append-only auth migration, аддитивные proto/REST/security enum contracts и explicit consumer tests. Локальный E2E использует собственные users A/B, trusted gateways, native notification и nonce-protected fake mailbox. Секреты и результаты вне Git. Shared native profile/keys/trust activation остаётся отдельным rollout TAS-553; rollback сохраняет recovery tombstones/receipts и не восстанавливает отозванные sessions.
