# Design

## Context

См. proposal.md. BillingCatalog.publish уже сериализует mutation/receipt и immutable catalog version, но не изменяет подписки. Tenant subscriptions/periods/entitlements принадлежат billing-service и защищены FORCE RLS; paid period terms неизменяемы. NotificationIngressService.CreateOwnerNotice обеспечивает mandatory inbox+email и frozen accepted_at receipt. SubscriptionCalendar сохраняет UTC anchor day/time и clamp. Новый механизм не использует next_plan_version_id добровольного plan change.

## Goals / Non-Goals

**Goals:** durable inbox clock, автоматическое bounded обнаружение всех подписок, one-time применение, API объявления и отдельные financial/effective snapshots.

**Non-Goals:** новые payment effects, изменение immutable invoice/period, перевод общего стенда на native или расширение ordinary client authority.

## Decisions

1. Append-only billing0015: tenant change_notices с уникальностью (tenant,newVersion), previous/new IDs, стабильным notice UUID, frozen warning seconds, receipt/inbox ID/time, effectiveAt/state. Изменяемое состояние технической доставки отдельно от frozen clock. В subscriptions добавляется created_at: исторические rows получают -infinity (не теряются при backfill), новые фиксируют создание. Publication timestamp и version отличают новые компании от уже существовавших.
2. Все tenant SQL выполняются в TenantTransactionExecutor с проверенным tenant контекстом. Глобальный catalog subscriber routing index хранит только UUID компании: отдельная служебная категория каталога, не финансовый tenant payload. SECURITY DEFINER trigger с fixed pg_catalog search_path добавляет UUID из NEW subscriptions, приложению запрещён прямой DML index. Миграционный backfill выполняет временная SELECT policy только для NOLOGIN migrator, затем удаляет её в той же транзакции; final tenant policies/roles неизменны. Worker читает только UUID keyset batch и durable cursor. Альтернатива ручного tenant allowlist не обеспечивает полный охват; снятие RLS с subscriptions недопустимо.
3. Purpose BILLING_PLAN_TERMS: exact self worker RPC со scopes billing:terms. Scheduler по умолчанию выключен; после проверки trust выполняет bounded global scan, затем fresh tenant authorize/install для каждого scope. Нет сетевых эффектов внутри SQL transaction; один недоступный tenant не останавливает проход. Durable cursor под row lock атомарно выбирает batch и сдвигается до сетевой работы; следующий круг повторяет failures/crash, а tenant effects остаются идемпотентными.
4. Tenant prepare под subscription lock выбирает все newer published versions того же code, опубликованные после создания подписки, и фиксирует стабильный notice UUID. Additive resolve_current_owner в CreateOwnerNotice требует пустой owner_user_id: notification-service сначала ищет исходный receipt по стабильному hash команды, затем читает current owner по отдельному exact-purpose Root RPC. Так lost response и последующая owner transfer не меняют hash/clock и не требуют retarget на стороне billing. Root возвращает только owner UUID/version/lifecycle и короткий authority lease; notification сохраняет прежнюю current-owner проверку перед inbox. Remote CreateOwnerNotice выполняется после commit; frozen receipt сохраняется под subscription lock. Additive admission fields содержат mandatory inbox UUID и его фактический createdAt, acceptedAt остаётся совместимым.
5. FREE date — warning end. Paid date — первая anchor boundary >= warning end; исходные monthly anchors, не фиксированные30 суток. Подписка без paid anchor сохраняет pending notice до появления authoritative anchor, не придумывает дату. Applied terms projection по времени используется для limit/capability entitlement, price — для будущего выбора/invoice; существующие financial snapshots неизменны. Manual plan changes и applied newer version supersede stale notices; одновременно наступающие версии выбираются монотонно.
6. Subscription protobuf/REST получают additive announcedTerms отдельным объектом с PlanVersion, inboxCreatedAt, effectiveAt/state; existing scheduled plan поля сохраняют прежний смысл. При due apply обновляются selected terms/version и новый entitlement; paid immutable history не переписывается. Существующий capability/quota evaluator видит новые limits/entitlement version и прежние usage/counters.

## Risks / Trade-offs

- Изменение owner между lookup и inbox → authoritative notification owner fence; stable frozen receipt имеет приоритет. Owner-transfer не запускает новый warning для уже созданного notice.
- Одновременные publish/subscribe/apply → publication/subscription timestamps, subscription row lock, unique notice/version, monotonic version comparisons; latest catalog selection для новых компаний остаётся прежней.
- Notification/Root outage → PENDING_INBOX и retry; нет даты от queued event. Email failure не влияет на committed inbox/date.
- Missed scheduler tick → entitlement/read refresh применяет только уже подтверждённые due notices, scheduler доводит остальные; SQL effects идемпотентны.
- Runtime roles/index → PG tests проверяют отсутствие прямого index DML, tenant RLS A/B, final единственную tenant_guard policy, только UUID projection в dispatch.

## Migration Plan

Сначала additive migration/proto consumers и notification receipt, затем billing worker/API. Перед opt-in scheduler настроить exact trust self/Root/notification edges. Shared activation остаётся TAS-553. При rollback выключить scheduler, сохранить notices/receipts/clock; applied условия не откатываются автоматически и financial history не меняется. Старый runtime не гарантирует дальнейшее применение due notices, поэтому rollback требует совместимого worker либо остановки публикаций и оперативного восстановления.
