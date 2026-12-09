# Published terms notices — TAS-483

Existing subscriptions discover later published versions of their selected plan code.
A new company still receives its chosen current published version immediately.
`change_notices` serializes preparation, the immutable mandatory-inbox receipt and
application under the subscription lock. Remote notification admission runs outside
the SQL transaction. A lost response retries the same notice UUID; notification
returns the original inbox before resolving an owner again.

The warning starts at the actual durable inbox `created_at`, never queue acceptance
or email delivery. `billing.plan-terms.warning-days` defaults to 30, range 1–365 full
UTC days. FREE applies at warning end. PAID applies at the first original monthly
anchor boundary at or after warning end, clamping short months. Until the first
confirmed paid anchor exists, `effectiveAt` is absent. A delayed first payment cannot
invent a boundary before actual paid coverage. Email failures retain the inbox/date
and retry through the existing native delivery worker.

`GET /api/v1/tenants/{tenantId}/billing/subscription` requires the current owner or
an independently verified scoped financial administrator. It exposes `currentTerms`
and `announcedTerms` (source CATALOG_NOTICE, version, price, limits, capabilities, inbox time, effective time,
state), separately from voluntary `scheduledPlanVersionId`/`scheduledEffectiveAt`.
Only this financial read adapter is enabled here; other financial adapters keep their
own readiness gates. Public nested plan views omit internal attachment metadata.

Applying due terms changes the selected catalog snapshot and effective entitlement,
emitting one `SubscriptionPlanTermsChanged`. It preserves invoices, paid-period
snapshots, money facts, voluntary selection, independent restrictions and usage.
An applied newer same-code version overlays older paid-period terms without changing
coverage or its calendar. Existing invoices/renewal assignments remain frozen. A new
renewal assignment chooses confirmed announced terms due by its target start; its
request must name that version. A valid older invoice can still settle after catalog
application, retaining its original paid-period snapshot and the newer selected terms.
The selection-generation fence still rejects a changed voluntary selection.
Lower limits reach existing quota owners/evaluators; counters and stored data are
never reset. Entitlement cache validity ends at the next confirmed notice boundary.

## Migration and authority

Append-only migration `0015-plan-terms-notices.sql` adds the tenant notice table and
subscription creation time (historical rows use `-infinity`). FORCE RLS remains on
tenant financial tables. A temporary SELECT policy restricted to the NOLOGIN
migrator backfills routing and is removed in the same migration transaction.
`catalog_subscriber_routes` is explicitly global **routing UUID only**, not a financial
view: application SELECT only, no direct DML; a fixed-search-path SECURITY DEFINER
subscription-insert trigger maintains it. `catalog_notice_scan` contains one atomic
cursor. Each claim advances before tenant/network work; circular bounded passes
retry failures and survive restart without holding a global lock across network I/O.

Native managed trust requires these exact service edges, alongside existing online
membership/contact and notification delivery edges:

| Issuer → audience | RPC / action | Purpose / exact scope |
| --- | --- | --- |
| billing → billing | PlanTermsService.Run / runPlanTerms (global) | BILLING_PLAN_TERMS / billing:terms |
| billing → billing | PlanTermsService.RunTenant / runTenantPlanTerms (tenant) | BILLING_PLAN_TERMS / billing:terms |
| billing → notification | NotificationIngressService.CreateOwnerNotice / createOwnerNotificationNotice | NOTIFICATION_INGEST / notifications:publish |
| notification → tenant | PlanTermsOwnerService.GetOwner / getPlanTermsOwner | BILLING_PLAN_TERMS / notifications:owner |
| gateway → billing | BillingService.GetSubscription / getSubscription | delegated current owner/admin / read |

Owner lookup returns only tenant/owner UUID, owner version, lifecycle and a lease
bounded to five seconds and caller expiry. Notification rechecks current owner before
admission. Worker entry rejects human credentials, wrong issuer/purpose/scope/tenant.
Global scan authority does not admit a tenant effect: each tenant obtains fresh context.

`billing.plan-terms.scheduler-enabled` defaults to **false**;
`billing.plan-terms.poll-interval` defaults to `30s`. Scheduler requires native context
and managed trust. Shared activation remains a separate TAS-553 decision. Rollback
disables the scheduler and retains all receipts/history; it does not revert applied
terms. An old runtime cannot guarantee due application: keep a compatible worker or
stop publishing and restore a compatible version. Never delete notices to restart clocks.

## Verification

Run the billing, notification, tenant, gateway and shared-contract harness checks
from the [verification matrix](../docs/agents/verification.md). Explicit required
selectors include PlanTerms migration/store/scan/calendar/read-authority tests.
PG tests use a mutable clock for exact before/at dates, paid anchors, immutable
financial history, concurrent apply, RLS and restart. Contract consumers are compiled
and checked separately from owned runtime acceptance.

`python3 scripts/harness/plan_terms_e2e.py` packages eight applications and runs owned
REST/mTLS/PostgreSQL/private-SMTP scenarios plus recovery/notification regressions.
The live notice verifies the actual future date, owner boundary, frozen retry and email
failure. A separate consistent historical catalog/subscription/receipt fixture verifies
due application and READ_ONLY with unchanged lifetime/usage state; it does not claim
thirty real days elapsed. Cleanup uses the signed run state; reports and keys stay in
ignored local output. This proves neither shared deployment nor a real payment provider.

The dedicated `PLAN_TERMS_NOTICE` inbox kind identifies catalog announcements.
Its tenantId/sourceEventId identify the company/notice; the subscription read is the
authoritative source of plan/effectiveAt, because the warning clock is committed only
after inbox creation. Company-admin role alone does not grant financial-owner reads.

A confirmed scheduled paid period that has started is already effective in the public
view. Under the subscription lock, catalog refresh materializes its backing selector
before discovering/applying notices. This does not create another selection operation,
version transition or event; it preserves pending voluntary intents, newer applied
same-code terms and all invoice/period snapshots. Obsolete notices are superseded.
