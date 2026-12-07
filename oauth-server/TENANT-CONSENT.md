# OAuth-согласие одной компании — TAS-543

Публичный контракт approval находится в [static OpenAPI](../api-gateway/src/main/resources/static/openapi.yml).
UI `/connect` реализуется отдельно в TAS-544. Окончательное Allow остаётся на origin
oauth-server, с прежними CSRF, cookie и защитой от framing.

## Переход пользователя

1. `GET /oauth/consent?state=...` проверяет текущую AS browser session и pending request.
   В native mode metadata содержит `tenant_required=true` и настроенный `connect_uri`.
2. Без `tenant_grant` страница делает `location.replace` на абсолютный HTTPS `/connect`
   с `state`, `client_id`, `scope` через `encodeURIComponent`; fragment не используется.
3. Приложение выбирает компанию и вызывает `POST /api/v1/auth/tenant-oauth-consents`
   с tenant web session, UUID `Idempotency-Key` и ровно `tenantId`, `authorizationRequestId`.
   Client/scopes/approved из браузера не принимаются.
4. Auth получает действующий pending request у AS, сравнивает аккаунт и только затем
   сохраняет approval. `403 ACCOUNT_MISMATCH` не расходует запрос; `409 INVALID_STATE`
   означает недействующий запрос/повторное одобрение другой компании. Outage — `503
   DEPENDENCY_UNAVAILABLE`, без записи. Ошибки содержат `details.code`.
5. Ответ201 содержит `grantId`, выбранный `tenantId` и только относительный
   `/consent?state=...&tenant_grant=...`. UI использует собственную фиксированную
   переменную OAuth origin и проверяет оба параметра ответа.
6. Возврат с grant выполняет private non-consuming inspection: account/client/state,
   expiry и текущая действительность grant. Страница показывает карточку, затем
   пользователь сам нажимает Allow и может убрать write. Claim происходит при Allow.
   Deny не передаёт grant/scopes и не расходует одобрение.

`tenant_choice=cancelled` показывает Deny и primary «Choose a company», без автоматического
redirect. Имя компании не принимается из query. Metadata `tenant_name` сейчас nullable:
grant authority владеет binding, но не display name. При отсутствии имени используется
«It will work only in the company you chose.». Если доверенный источник имени будет
добавлен, клиент уже поддерживает отображение безопасным `textContent`/`bdi`.

## Внутренние границы

`POST /internal/authorizations/resolve` защищён существующим service Basic credential
по HTTPS, принимает только SHA-256 digest state и возвращает active/account/client/scopes/expiry.
Чтение использует индекс `consent_state_sha256`; сохранение digest и authorization
выполняется одной транзакцией. Raw state, cookie и grant secret не передаются в этом lookup.
Auth запрещает redirects и ограничивает timeout/response size. Межсервисного вызова
внутри DB-транзакции нет; финальный claim повторно проверяет binding после возможной гонки.

`OAuthIdentityService/InspectTenantOAuthGrant` — additive read-only RPC с прежним
identity service credential. `ClaimTenantOAuthGrant` остаётся единственной командой,
расходующей approval. Старые proto поля client/scopes/approved оставлены deprecated:
если они переданы, обязаны точно повторять проверенные pending facts.

## Настройка и проверки

- `TASKA_B2B_TENANT_OAUTH_ENABLED` (auth) и `OAUTH_TENANT_GRANTS_ENABLED` (AS) включаются вместе.
- `OAUTH_APPLICATION_CONNECT_URI` — абсолютный HTTPS URL с путём ровно `/connect`,
  без query/fragment/userinfo. В native mode отсутствие/неверное значение останавливает запуск.
- Native AS → auth использует mTLS (`taska.rpc.tls.ca-certificate`, `certificate`, `private-key`),
  затем отдельный identity credential. Classic transport остаётся прежним.
- Auth использует существующий OAuth bridge: origin private lookup выводится из настроенного
  grant validation URI. Новое browser-provided origin не используется.

Сначала применяются additive migration/RPC и совместимые приложения, затем включаются
флаги в согласованной среде. Rollback отключает флаги, сохраняя bindings и миграцию.
Миграция `0003` выполняет backfill только строк с непустым pending state и создаёт индекс
в транзакции. Она удерживает блокировку таблицы до commit: это не online migration.
Для общей БД оператор планирует окно обслуживания OAuth (включая classic consent),
проверяет размер `oauth2_authorization` и длительность миграции на копии, приостанавливает
новые consent/code exchange на время применения и возобновляет их после readiness.
Для большой БД нужен отдельный план пакетного backfill/concurrent index до rollout;
автоматическое включение native режима не заменяет это условие (TAS-553).
Shared rollout отслеживается отдельно (TAS-553); merge не доказывает native stage/claude.ai E2E.

Проверки включают PostgreSQL/protocol tests oauth/auth, HTTP boundary gateway, browser
consent assets, полные harness модулей и явные auth IT. Собственные fixture credentials
и отчёты остаются вне Git; после финального ревью повторяются затронутые E2E.

Browser asset tests: `node --test scripts/harness/browser-tests/tenant-consent.test.js` при доступном
модуле `playwright` и локальном Chrome (`BROWSER_CHANNEL` меняет канал). Они запускают
собственный HTTP fixture и отдельный browser context, не используют пользовательские cookies.

Сквозной локальный прогон: `python3 scripts/harness/tenant_oauth_consent_e2e.py` с теми же Node/Playwright/Chrome prerequisites и JDK 21. Он запускает собственные gateway, auth, tenant, billing и OAuth AS; проверяет реальный вход, minimal REST approval, ACCOUNT_MISMATCH, отсутствие fork, ручной Allow, сужение scopes, code/refresh и tenant binding, cancel/Deny. UI выбора компании TAS-544 представлен REST-контрактом. Shared stage и внешний MCP client не участвуют. Результат, SHA/JAR fingerprints и ownership-checked cleanup записываются вне Git; повторный cleanup поддерживает `--cleanup <state.json>`.
