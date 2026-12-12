# TAS-345: current global administrative access

A current GLOBAL_ADMIN who has completed ADMIN_EMAIL_MFA can select an existing,
non-deleting company using CreateTenantSession, even without tenant or project membership.
The session is durably marked administrative, carries membership version 0, and the JWT
contains administrative=true without membership_generation. An ordinary session cannot
be promoted by changing request claims. Every credential resolution and downstream RPC
checks the current primary account, role, assurance, session, expiry and exact tenant.
Removing GLOBAL_ADMIN immediately invalidates use and refresh of these sessions.

GET /api/v1/admin/tenants accepts only a global web session and reconciles current
role/MFA with auth before calling a dedicated security-definer catalog function.
It uses bounded keyset pagination, omits caller membership and does not widen runtime RLS.
GET /api/v1/tenants retains its ordinary active-membership semantics.

## Supported paths

The closed route inventory in AdministrativeAccess permits the existing native
project, issue, workflow, metadata and attachment routes, tenant metadata/rename,
membership administration, invitation administration, capabilities and quota reads.
Native quota reservation/continuation retains the actor and selected scope.
Only the currently wired financial reader (GetSubscription) is enabled; unavailable
financial/provider adapters remain fail-closed. Administrative access does not create
payment evidence or owner payment consent. Future admin PAT/OAuth issuance belongs to
TAS-499 and is not enabled here.

Current web administrators bypass business ACL, feature flags, financial read-only,
owner pause, platform block and business limits. Actual usage/reservations still count.
The current tenant lifecycle, referenced-resource existence, last administrator and
owner protection, If-Match, idempotency and schema invariants remain mandatory.
No membership, project role, successful payment or resolved restriction is fabricated.
Capabilities expose membershipVersion=0 when there is no caller membership; self-leave
and personal tenant-token issuance remain unavailable in an administrative session.
The signed administrative scope may be narrowed during delegation but cannot gain write
scope or MODIFY level. Native quota writes also require MODIFY even where replay
consumption is handled by domain receipts rather than the transport mutation flag.

## Audit and verification

Domain audit rows keep the actual actor. The tenant boundary records selected
administrative calls and their success/denial after domain completion; selection and
catalog reads have dedicated audit records. No email, tokens or private payload are
copied into this audit. Project/issue/workflow retain their existing authorization audit.

Run scripts/harness/global_admin_access_e2e.py for the owned native REST/mTLS/PostgreSQL
scenario. Auth/tenant PostgreSQL tests cover durable session selection/rotation/replay,
role and MFA revocation, forged administrative context, catalog isolation, membership
integrity and ordinary ACL regressions. Real MFA delivery/enrollment is covered by
the separate admin-email enrollment scenario from TAS-481.

## Приглашения без членства (TAS-568)

В выбранной административной сессии автором остаётся реальный администратор. Миграция
`0025-administrative-inviter.sql` добавляет признак `administrative_inviter`. Для прежних
строк он ложный, `inviter_version` по-прежнему обозначает поколение членства. Для
административных приглашений хранится поколение аккаунта, подтверждённое при выпуске.
Выход из браузера не отзывает уже выданное приглашение. Обычные ограничения получателя
сохраняются, включая запрет приёма при паузе или блокировке компании.

Сначала обновите auth и разрешите управляемое ребро tenant-service → auth-service,
`ru.taska.b2b.v1.InvitationAccountService/CheckAdministrativeInviter`, action
`checkAdministrativeInviter`, SERVICE, purpose `membership`, scope `invitation:issuer`,
BOUND, только чтение. Затем обновите вместе tenant-service и его воркеры. Старый
воркер сочтёт приглашение отправителя без членства отозванным. При откате прекратите
новый административный выпуск и завершите ожидающие административные приглашения
до возврата старого воркера. Сохраните миграцию.

Роль, активность и поколение проверяются у auth до выдачи секрета и вступления.
Сверка ожидающих приглашений освобождает резерв после снятия роли. До очередной
сверки в списке ещё может отображаться PENDING. При недоступности auth положительное
решение не выдаётся, временный сбой не освобождает резерв.

Курсор списка связан с поколением аккаунта. При смене поколения начните просмотр
с первой страницы. Обычный повторный вход сам по себе курсор не меняет.

При вступлении по административному приглашению tenant ещё раз запрашивает auth после
проверки получателя. На одно ожидание блокировки отведена 1 мс, на проверку и локальную
запись вместе — 1 с. При превышении лимита запрос возвращает временную ошибку и
откатывает запись. При повторе права проверяются заново. Решение auth и изменения в
tenant принадлежат разным транзакциям. Отзыв роли после решения auth может совпасть
с уже выполняющейся записью. Повтор для ACCEPTED доступен только прежнему получателю,
не выдаёт новое членство и не требует сохранения роли отправителя.

Локальная проверка использует собственные PostgreSQL, mTLS и SMTP.

```sh
python3 scripts/harness/administrative_invitations_e2e.py
```
