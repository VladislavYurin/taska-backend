# TAS-376. Подготовка приватных сервисов

Этот шаблон дополняет внутренний стек двумя сервисами. Предварительно нужны выделенные
tenant_db и billing_db с именами tenant-db и billing-db, приватная сеть, auth-service
на порту 9090, доверенные сертификаты PostgreSQL и отдельные управляемые ключи RPC.
Публичных портов нет. Доступ извне возможен только через настроенный отдельно Gateway.
Общий шаблон bootstrap в common-lib принимает service=tenant или service=billing.

## Проверка до запуска

На выделенном стенде создайте каталог инвентаризации вне Git с доступом только оператора.
Инструмент принимает JSON версии 1 из доверенной системы наблюдения. Возраст данных менее
пяти минут. Структуру без чувствительных значений показывает fixture в
[тесте](../../../scripts/harness/test_b2b_preflight.py). Время задаётся целыми секундами UTC.

```sh
docker compose --env-file "$B2B_ENV_FILE" -f infra/b2b/v1/compose.json config --quiet
psql -X -qAt -d tenant_db -v service=tenant -f infra/b2b/v1/roles.psql
psql -X -qAt -d billing_db -v service=billing -f infra/b2b/v1/roles.psql
python3 -B scripts/operations/b2b_preflight.py --inventory "$INVENTORY" --environment SANDBOX
python3 -B scripts/operations/b2b_preflight.py --inventory "$INVENTORY" --environment SANDBOX --probe rpc "$EXPECTED_KID"
```

Команды psql только читают роли. Перенесите результаты в services.tenant.roles и
services.billing.roles. Для каждого сервиса учётная запись приложения отделена от deployer.
Только deployer может переключиться на migrator. У migrator нет LOGIN. Запрещены
SUPERUSER, BYPASSRLS, наследование, репликация, создание ролей и баз данных.

В защищённом файле переменных нужны TASKA_PRIVATE_NETWORK и RPC_TRUST_DIR. Для каждого
префикса TENANT и BILLING задайте *_IMAGE с digest, *_IDENTITY_DIR и *_SECRET_DIR.
Каталоги должны быть отдельными для каждого сервиса и доступны ему только для чтения.

- В RPC_TRUST_DIR находится trust.json. В *_IDENTITY_DIR находятся ca.crt, tls.crt, tls.key
  и active.signing.json. RPC использует взаимную аутентификацию и обязательный клиентский сертификат.
- *_SECRET_DIR загружается как Spring configtree. Имена файлов совпадают с переменными
  *_SPRING_R2DBC_PASSWORD, *_SPRING_LIQUIBASE_PASSWORD, TENANT_PLATFORM_FLAGS_CURSOR_KEY,
  TENANT_INVITATION_SECRET, TENANT_MEMBERSHIP_CURSOR_KEY и BILLING_CATALOG_CURSOR_KEY.
  Не помещайте туда свойства, изменяющие профиль доверия или уровень журналирования.
- В secretRefs указывайте только ссылку и результат проверки разрешения этой ссылки.
  Система наблюдения сверяет разрешённые ссылки с фактически смонтированными материалами,
  отпечаток образа, SPIFFE ID, закрытый префикс хранения, точный Kafka ACL, отсутствие
  отладочной записи и демонстрационных данных. Проверяющий инструмент не подключается к кластеру.
- Для LIVE нужны отдельные ключи, совпадающая среда проверенного webhook, действующие
  версии правил и готовность провайдера по [TAS-519](../../../billing-service/COMMERCIAL-READINESS.md).
  Шаблон не активирует Stripe, обработчики входящих событий или реальные списания.

## Ротация

Для auth и rpc предоставьте раздельные наборы ключей. Зафиксируйте подтверждение нового
kid каждым проверяющим сервисом. Старый signer должен остановиться не позже переключения.
Оставьте предыдущий ключ проверки до lastSignedAt плюс maxIssuedTtl плюс пять секунд.
В момент достижения границы ключ уже необходимо удалить. При компрометации уберите его
из trusted и сразу внесите в revoked. Проба неизвестного или отозванного kid отклоняется.
Результат ready не подменяет криптографическую проверку подписи сервисом.

Любое нарушение возвращает ready=false и код завершения 1. В stdout попадают только
фиксированные статусы. Для живой среды отдельно проверьте доступность систем, права,
политики и readiness. Ни одна приведённая команда не выполняет развёртывание.
