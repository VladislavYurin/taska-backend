# TAS-561: общий стенд в режиме native companies

Операторский набор переводит общий стенд (`taska-backend-ocrjz9` в Dokploy) из classic в
режим native companies: доверенный RPC (mTLS + JWS + `trust.json`), сессии компаний,
FREE через SoftHSM, отдельные базы tenant и billing, отдельные роли БД для сервисов
tenant-storage. Код сервисов не меняется. Набор генерирует ключевой материал, снимок
доверия и overlay и держит снимок свежим.

## Состав

| Файл | Назначение |
| --- | --- |
| `native_ops.py` | `init`, `refresh`, `rotate`, `check`, `manifest`, `edges`. Python stdlib + `openssl` 3. |
| `hsm.sh` | Ставит `libsofthsm2` из пакетов базового образа tenant-service и один раз создаёт FREE-токен. |
| `native.compose.yml` | Последний `-f` команды: tenant-db, billing-db, роли БД, группа 2561, SoftHSM, trust для mcp-server. |
| `initdb/*.sql` | Роли `taska_<svc>_*` для project/workflow/issue/notification (для issue ещё `pg_trgm`). |
| `edges.json` | 666 рёбер доверия: 664 из объединения фикстур и 2 из `edges-added.json`. |
| `ops.compose.yml` | Отдельный raw compose «native-ops» в Dokploy: init, SoftHSM и обновление trust. |
| `JavaTrustCheck.java` | Проверяет материал настоящим `ManagedRpcTrust`. |
| `MANIFEST.sha256` | Хэши файлов, которые забирает native-init. |
| `test_native_ops.py` | Тесты. |

## Что лежит на хосте

`TASKA_NATIVE_ROOT=/srv/taska-native` есть только на хосте, в Git и в Dokploy его нет:

```
ops/            0700 root  CA (ca.key), state.json, generation, копия native.env, bin/ (файлы native-init)
trust/          0755       trust.json 0444, без подписи, переписывается каждые 20 с, validUntil = now+110 с
<identity>/     0750 root:2561, файлы 0640: ca.crt tls.crt tls.key active.signing.json [application.properties]
tenant-service/ ещё hsm.pin, java.security, free-purpose.properties
tenant-hsm/     0750 root:2561: softhsm2.conf, taskafree.cfg, lib/libsofthsm2.so, tokens/ (2770, файлы 0660)
```

Идентичностей двенадцать: девять trust-сервисов, `oauth-server`, `mcp-server` и
`taska-operator` (TAS-481). Контейнеры читают свои файлы через `group_add: ["2561"]`,
поэтому uid внутри образа не важен.

`/etc/dokploy/taska-native` — это каталог, откуда compose CLI Dokploy берёт файлы (Dokploy
монтирует его по тому же пути). В нём лежат `native.env` (0600, root), `native.compose.yml` и
`initdb/`. Все три пишет `init`. **`native.env` содержит сгенерированные пароли ролей БД.** Его
копия хранится в `ops/native.env`. Если потерять обе, пароли к живым базам пропадут, и их
придётся менять через `ALTER ROLE` под суперпользователем базы.

Сертификаты: собственный CA RSA 2048 на 3 года. Листы RSA 2048 выпускаются на 1 год,
`serverAuth,clientAuth`. В каждом ровно один URI SAN `spiffe://taska/stage/<id>` и
`DNS:<id>`, `DNS:localhost`. Ключи подписи Ed25519 действуют 1 год (`notAfter` в trust).

Секреты `application.properties` генерируются по одному разу и при повторном `init` не
меняются. Что пишется:
- auth: пара сессий Ed25519, receipt key, кольца account-security и recovery, ссылка
  `https://taska.ozero.dev/reset-password`;
- tenant: два ключа курсоров и секрет приглашений;
- billing: `BILLING_CATALOG_CURSOR_KEY`.

FREE: в тестовом токене SoftHSM ключ HmacSHA256 `taska-free-eligibility-v1`
(неизвлекаемый), версии active и matching равны 1. `free-purpose.properties` с версией
`STAGE-TEST-<дата>` действует 180 дней, `init` продлевает его за 14 дней до конца. **Это
тестовый документ стенда. Для настоящего контура нужен файл от владельца данных.**

## Подготовка native-ops (до окна, стенд не трогает)

1. Ветка `codex/TAS-561-native-stage` должна быть в `VladislavYurin/taska-backend`.
   Закрепите коммит:
   ```sh
   REF=$(git rev-parse <коммит>)
   git show "$REF:infra/native-stage/MANIFEST.sha256" | sha256sum   # → NATIVE_OPS_MANIFEST_SHA256
   ```
2. В Dokploy создайте raw compose «native-ops» с содержимым `ops.compose.yml`.
   В Environment задайте `NATIVE_OPS_REF=<40 hex>` и `NATIVE_OPS_MANIFEST_SHA256=<64 hex>`.
   Оба значения не секретные.
3. Deploy. Что происходит:
   - `native-init` скачивает файлы по закреплённому коммиту, сверяет каждый sha256,
     ставит их в `/srv/taska-native/ops/bin` и запускает `init`. `init` идемпотентен:
     существующие ключи, сертификаты и пароли не трогает.
   - `native-hsm` (eclipse-temurin:21-jre, та же база, что у tenant-service) ставит
     библиотеку и проверяет её через `ldd`. Токен создаётся только при пустом `tokens/`.
     Существующий токен не пересоздаётся никогда.
   - `native-trust` (`restart: always`, без сети) переписывает `trust.json`. На ошибке он пишет
     в лог тип ошибки и продолжает работать. **Если он остановится, через 110 с перестанут
     проходить все доверенные RPC.**
4. Проверка (печатает только `ok`/`FAIL`, значения не печатает):
   ```sh
   docker run --rm -v /srv/taska-native:/srv/taska-native:ro -v /etc/dokploy/taska-native:/etc/dokploy/taska-native:ro \
     python:3.12-slim python3 -I /srv/taska-native/ops/bin/native_ops.py check
   ```
   Настоящий `ManagedRpcTrust` на том же материале. `lib/` берётся из BOOT-INF/lib
   auth-service.jar, см. раздел про TAS-481:
   ```sh
   docker run --rm -v /srv/taska-native:/srv/taska-native:ro -v /root/operator-libs:/libs:ro \
     maven:3.9.14-eclipse-temurin-21 java -cp '/libs/*' /srv/taska-native/ops/bin/JavaTrustCheck.java /srv/taska-native stage
   ```

## Окно переключения

Нужен согласованный слот: стенд будет недоступен, данные classic уходят в архив.

1. В Dokploy остановите compose `taska-backend-ocrjz9` (Stop).
2. Заархивируйте и удалите тома данных. Удаляются базы auth, project, workflow, issue,
   notification, admin и oauth, а также kafka. Остаются rustfs, grafana, prometheus и
   pgadmin.
   ```sh
   docker volume ls --filter label=com.docker.compose.project=taska-backend-ocrjz9
   A=/srv/taska-archive/$(date -u +%Y%m%d); install -d -m 0700 "$A"
   for v in pg_auth_data pg_project_data pg_workflow_data pg_issue_data pg_notification_data pg_admin_data oauth-db-data kafka_data; do
     docker run --rm -v "taska-backend-ocrjz9_$v:/v:ro" -v "$A:/a" alpine:3.20 tar czf "/a/$v.tgz" -C /v . && docker volume rm "taska-backend-ocrjz9_$v"
   done
   ```
3. Убедитесь, что native-ops задеплоен и `check` без FAIL.
4. В Dokploy → compose → Advanced → Command вставьте `NATIVE_COMMAND` из
   `infra/oauth-stage/configure.py`, без префикса `docker`. `configure.py sync-command`
   эту команду сохраняет. Ветка Dokploy должна быть develop не старше 38459ba2: overlay
   `docker-compose.native.stage.json` и `infra/{tenant,billing}/init.sql` берутся из checkout.
5. Deploy. tenant-service и billing-service собираются из того же checkout и получают теги
   `taska-native/*:stage`. Базы поднимаются на чистых томах, роли создают initdb-скрипты.
6. Пробы, затем первый администратор, затем компании доставки.

## Пробы

```sh
curl -s -o /dev/null -w '%{http_code}\n' -H 'X-Request-Id: not-a-uuid' https://api.taska.ozero.dev/api/v1/tenants
```
`400` значит native (`GatewayContextFactory.java:315`), `401` значит classic.

Ещё проверки:
- `docker exec taska-tenant-service ldd /run/hsm/lib/libsofthsm2.so | grep 'not found'` должен
  ничего не вывести;
- `docker logs taska-tenant-service 2>&1 | grep -i 'current_user\|liquibase'` — в логе не
  должно быть ошибок проверки роли;
- в логах native-trust раз в 5 минут появляется строка с поколением снимка.

## Первый администратор (TAS-481)

На чистой базе `UserInitializer` создаёт GLOBAL_ADMIN `admin@adminov.ru` с паролем
`ADMIN_PASS` из classic `.env`. Код `ADMIN_LOGIN` на этот адрес дойти не может, поэтому
адрес меняют процедурой R03 (`auth-service/ADMIN-EMAIL-ENROLLMENT.md`). Рёбра
`taska-operator → auth-service Start/Confirm` уже есть в `edges.json`.

```sh
install -d -m 0700 /root/operator-libs /root/tas481
docker cp taska-auth-service:/app/app.jar /root/tas481/auth.jar
cd /root/operator-libs && unzip -q -j /root/tas481/auth.jar 'BOOT-INF/lib/*'
docker exec taska-auth-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "select id from taska.users where email = '\''admin@adminov.ru'\''"'
```

`/root/tas481/start.json` (0600). `material` указывает на каталог внутри контейнера, см.
монтирование ниже:

```json
{"material": "/material", "environment": "stage", "issuer": "taska-operator", "authPort": 9090,
 "mode": "start", "user": "<UUID>", "email": "<новый адрес>", "reason": "TAS-481-R03-<номер>",
 "key": "<новый UUID>"}
```

```sh
docker run --rm --network container:taska-auth-service \
  -v /srv/taska-native/taska-operator:/material/taska-operator:ro -v /srv/taska-native/trust:/material/public:ro \
  -v /root/operator-libs:/libs:ro -v /root/tas481:/req:ro -v <checkout>/scripts/operations:/ops:ro \
  maven:3.9.14-eclipse-temurin-21 java --class-path '/libs/*' /ops/AdminEmailOperator.java /req/start.json
```

Ответ содержит `challengeId`. Код из письма кладётся в `confirm.json` (`mode: "confirm"`,
`user`, `challenge`, `code`, новый `key`). Код никогда не передаётся аргументом. После
этого удалите `/root/tas481`.

## Компании для доставки уведомлений

`TASKA_NATIVE_DELIVERY_TENANTS` сначала стоит заглушкой UUID. Когда появится первая
компания, впишите её UUID (несколько — через запятую) в
`/etc/dokploy/taska-native/native.env`, затем Redeploy backend. Следующий `init` перенесёт
правку в `ops/native.env`: правки в каталоге Dokploy имеют приоритет.

## Откат

1. Stop compose `taska-backend-ocrjz9`. Тома native при желании заархивируйте так же, затем
   удалите их.
2. Восстановите архив: `docker volume create taska-backend-ocrjz9_<v>`, затем
   `docker run --rm -v taska-backend-ocrjz9_<v>:/v -v $A:/a:ro alpine:3.20 tar xzf /a/<v>.tgz -C /v`.
3. Очистите поле Command и выполните `python3 infra/oauth-stage/configure.py sync-command`.
   Пустую команду он заменит обычной OAuth-командой. Затем Deploy. Контейнеры tenant-db и
   billing-db уберёт `--remove-orphans`.
4. native-ops можно остановить. `/srv/taska-native` не удаляйте: в нём ключи и токен FREE.

## Ротация

- Лист и ключ подписи одной идентичности:
  ```sh
  docker run --rm -v /srv/taska-native:/srv/taska-native python:3.12-slim \
    python3 -I /srv/taska-native/ops/bin/native_ops.py rotate --identity issue-service --grace-hours 24
  ```
  Сначала в trust попадают новый отпечаток и новый ключ, потом подменяются файлы. Старые
  остаются доверенными на `--grace-hours`. Ключ подписи сервис перечитывает сам. Для
  нового TLS-листа перезапустите контейнер в пределах окна доверия.
- CA: удалите `ops/ca.key` и `ops/ca.crt`, затем перезапустите native-init. Все листы будут
  выпущены заново. Перезапуск всего стека обязателен, на это время стек недоступен.
- `free-purpose.properties` продлевает native-init, принудительно —
  `init --renew-free-purpose`. Затем перезапустите tenant-service.
- Пароли ролей БД: `ALTER ROLE` под суперпользователем базы, правка `native.env` (и
  `ops/native.env`), затем Redeploy.

## Рёбра доверия

Для нового закреплённого коммита backend рёбра пересобираются. Симуляция `collect.py` +
`union.py` проигрывает все `*_e2e.py` и `trusted_rpc_e2e.py:175-186` и выбрасывает
`classic-avatar-reader`. Затем:

```sh
python3 native_ops.py edges --union <edges-native-union.json>   # + edges-added.json → edges.json
python3 native_ops.py manifest
```

`edges-added.json` содержит два ребра из readiness-документа (`docs/b2b/native-rollout-readiness.md:73-80`).
Каждое подтверждено кодом, ссылки лежат в поле `_source`.

## Известные пробелы и вопросы к владельцу backend

- 11 маршрутов gateway без рёбер закрыты отказом. Рёбра не добавлены, потому что форму
  нельзя доказать по коду.
  - **CreatePersonalAccessToken.** В native он выпустил бы токен без `integration_grant_id`
    (`PersonalAccessTokenService.java:78-83`). Такой токен не принимают
    `GatewayCredentialResolver.java:186-218` и `TenantPersonalTokenStore.java:373-375`.
  - **Block/Unblock/ResetCredentialLockout/UpdateUserDisplayName и AdminInviteUser** (обе
    пары: gateway→admin-service и admin-service→auth). В openapi block и unblock помечены
    «только для прежнего режима» (`static/openapi.yml:2380-2440`). В native есть только
    `admin-global-accounts.proto:8-13` (BLOCK/UNBLOCK/роли). Замены для имени, сброса
    блокировки и приглашения нет.
  - **ReleaseStorageUsage.** Покрыт только SERVICE `STORAGE_CLEANUP`. Удаление вложения
    нужно проверить на стенде.
- Возможна нехватка рёбер ADMIN_PAT/ADMIN_OAUTH `accounts:manage` для b2b
  `AdminUserManagementService` Get/Change/AdminDeleteAccount (`GatewayContextFactory.java:525-527`,
  `TenantManagementClient.java:1390`, `AuthRpcTrustBackend.java:251-263`).
- После `REVOKE CONNECT ... FROM PUBLIC` к базам project/workflow/issue/notification
  подключаются только роли `taska_<svc>_*` и суперпользователь из `.env`. pgadmin
  (`prepare.py:19`) и admin-service `ADMIN_RO_*`/`ADMIN_OUTBOX_WRITE_*` работают, только
  если в `.env` для них стоит суперпользователь. Отдельных RO-ролей нет ни в одном
  production bootstrap, на чистых томах их не будет. Межсервисных чтений чужих баз нет.
- SoftHSM 2.6.1 не умеет umask. `hsm.sh` в конце выставляет группу и права
  (`tokens` 2770, файлы 0660). Новые объекты, которые создаст сам tenant-service, получат
  0600 от его uid. Сейчас сервис объектов не создаёт.
- `hsm.sh` передаёт PIN аргументом `softhsm2-util`/`keytool`. Он виден в `ps` только
  внутри одноразового контейнера native-hsm.
- Исправить upstream:
  - overlay не даёт mcp-server `TASKA_RPC_TRUST_SNAPSHOT`/`SIGNING_KEY`/trust mount и
    `TASKA_RPC_TRUST_AUTH_HOST`/`PORT` (по умолчанию 9091 вместо 9090) — B1. Здесь это
    закрывает `native.compose.yml`;
  - `test_native_rollout_readiness.py` должен это проверять.

## Тесты

```sh
# из корня репозитория; нужен OpenSSL 3, на macOS LibreSSL без Ed25519
docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -v "$PWD/infra/native-stage:/src:ro" -w /src \
  python:3.12-slim python3 -m unittest -v test_native_ops
(cd infra/oauth-stage && python3 -m unittest)
```
