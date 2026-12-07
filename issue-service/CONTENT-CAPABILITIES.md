# Content capability admission — TAS-495

Native issue CRUD/assign/transition, comments, worklogs, labels, watchers, links,
attachment deletion and new uploads use the shared evaluator with current actor,
credential/scopes, membership, project ACL, lifecycle, flags and billing. REST and
signed direct RPC enter the same domain path. There are no separate core action flags.

Each new mutation reconciles quota observations online after principal/project
permission checks. Issue reads the maximum `lifetime_created` of nonretired counters
in its own tenant transaction. Current catalog terms decide the limit: equality (50
for initial FREE) only denies creation; strictly greater closes ordinary content
writes throughout the company. Counters never decrease on ordinary issue deletion.

Root's internal `ContentQuotaService/GetContentStorageQuota` reads authoritative
committed effects plus active reservations in one read-only SQL snapshot. The RPC
requires a current managed `issue-service` identity, `billing` purpose, exactly
`read`, the actual selected tenant, mTLS and signed context. It exposes no file,
project or user data. It does not update counters, acquire reservation locks or call
back to issue policy, including when called during Root reserve admission.

Configure the exact managed trust edge:

- issuer/service identity: `issue-service`; audience: `tenant-service`;
- RPC: `ru.taska.b2b.v1.ContentQuotaService/GetContentStorageQuota`;
- action: `getContentStorageQuota`; credential kind: `SERVICE`;
- purpose: `billing`; scopes: `read`; tenant mode: `BOUND`.

Entitlement.version is a canonical positive int64 decimal string, validated by
EntitlementProjection (no leading zeros or UUID). The returned entitlement version
and storage limit must equal current issue decision terms. Missing primary, invalid counts, overflow, unknown limit or inconsistent
versions fail closed as a dependency outage (503); no cached allow, fake zero or default plan is used. Reads have
a five-second deadline. Online reconciliation is the selected TAS-460 integration;
quota outbox delivery is not required for admission correctness and is not activated.
Independent root/financial restrictions remain unioned. Resolving storage excess does
not clear task excess, owner pause, platform block or dispute.

Accepted attachment lookup/replay/confirm follows its existing durable lifecycle;
ATTACHMENT_UPLOAD=false denies new uploads, while an accepted upload can finish
according to its saved conditions and current authority. Direct attachment deletion
remains a content write in READ_ONLY. Project cleanup has a separate bound purpose.
A new upload intent and its admission are transactional: refusal rolls back the
intent; an existing key is looked up without a new admission. Global avatars have a separate TAS-550/TAS-366 policy and do not consume tenant bytes.

Administrative business exceptions come from the current verified primary decision,
retain audit and count actual usage. A GLOBAL_ADMIN string in a payload, USER_PAT or
bare service identity does not create an exception.

Rollout: deploy the additive Root RPC and exact managed edge before updated issue.
Missing deployment/edge denies new content writes; it does not silently permit them.
No database migration or shared native activation is performed by this change.
Admission observations are not a distributed transaction: each quota owner retains
its atomic create/reservation accounting and domain authorization rechecks current
facts. Accepted lifecycle recovery is not converted into a new admission.

Checks:

```sh
python3 scripts/harness.py check --module grpc-common-lib
python3 scripts/harness.py check --module issue-service
python3 scripts/harness.py check --module tenant-service
python3 scripts/harness/issue_capabilities_e2e.py
```

The last command starts owned local PostgreSQL, S3, Kafka and seven packaged services,
uses REST plus signed mTLS RPC and cleans its own Compose project in finally. Storage
excess uses a synthetic immutable ledger fixture, not a materialized large file.
It is not shared-stage activation, payment settlement or an external MCP-client test.
