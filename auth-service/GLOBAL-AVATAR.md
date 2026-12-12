# Общий аватар аккаунта

Один аватар принадлежит аккаунту и виден во всех компаниях, в которых актор имеет право его читать.
Загрузка не создаёт tenant reservation и не меняет квоты компаний. Маршруты записи принимают web-сессию.

Действующий клиент продолжает использовать `upload-url → PUT → confirm`. Для PUT нужны выданная ссылка,
исходный размер и тот же `Content-Type`. В ответе confirm остаются метаданные и `downloadUrl`, пригодный
для прямой загрузки изображения браузером. Для нового аватара ссылка подписана на конкретную версию.
Проверка видимости проводится при выдаче ссылки, ранее выданная ссылка действует до своего срока.
Для аватаров, сохранённых до миграции, сохраняется прежний путь чтения.
При чтении чужих аватаров через каталог компания, порядок UUID и сведения о каждом найденном
участнике должны соответствовать запросу членства. Неполный или несогласованный ответ
останавливает выдачу профилей и ссылок до обращения к хранилищу.

Размер проверяется отдельно от вложений. Верхняя граница публичного API составляет 2 000 000 байт.
`taska.avatar.max-size-bytes` может дополнительно ограничить размер. GET `/api/v1/users/me` возвращает
независимое поле `avatarUpload` с текущей доступностью, причинами отказа, пределом и допустимыми типами.

## Условия включения

Auth-service читает `AVATAR_UPLOAD` онлайн из Root перед выдачей upload-url и подтверждением.
В native используется существующий managed RPC. В classic отдельный исходящий клиент подключается
к тому же Root. Для новых загрузок bucket аватаров должен поддерживать versioning.

Для classic заранее подготовить доступный tenant-service с работающим `RpcTrustControlService` в его
доверенном контуре. В общую [актуальную конфигурацию доверия](../docs/security/rpc-service-identity.md)
добавить `classic-avatar-reader` с отдельными сертификатом `spiffe://taska/<environment>/classic-avatar-reader`
и Ed25519-ключом подписи. Выдать одно разрешение от `classic-avatar-reader` к `tenant-service` на
`ru.taska.b2b.v1.PlatformService/GetPlatformConfigurationSnapshot` с action `getPlatformConfigurationSnapshot`,
kind `SERVICE`, scope `read`, purpose `admin`, serviceIdentities `classic-avatar-reader`, tenantMode `NONE`.
Это назначение служебного чтения снимка, без доступа к RPC управления флагами.

В classic auth-service задать свойства с путями к выпущенным для него материалам:

```properties
taska.avatar.classic-root.enabled=true
taska.avatar.classic-root.host=tenant-service
taska.avatar.classic-root.port=9099
taska.avatar.classic-root.authority-host=auth-trust.internal
taska.avatar.classic-root.authority-port=9091
taska.avatar.classic-root.trust-snapshot=/run/classic-root/trust.json
taska.avatar.classic-root.signing-key=/run/classic-root/active.signing.json
taska.avatar.classic-root.ca-certificate=/run/classic-root/ca.crt
taska.avatar.classic-root.certificate=/run/classic-root/tls.crt
taska.avatar.classic-root.private-key=/run/classic-root/tls.key
```

`authority-host` и `authority-port` указывают на действующий mTLS endpoint `RpcTrustControlService`.
Classic сохраняет `taska.rpc.context.enabled=false` в Gateway и auth-service. Если Root или разрешение
недоступны, upload-url и confirm возвращают 503. Чтение сохранённых аватаров и удаление доступны
по прежним правилам. Перед переключением classic на эту версию проверить состояние Root и scoped RPC,
версионирование bucket и доступ к опубликованному адресу S3 из клиента.

Выключенный флаг отклоняет выдачу URL, confirm и его повтор. Сохраняются действующий аватар и исходный
срок временной загрузки. Удаление активного аватара из собственной web-сессии не зависит от флага.

## Административная замена

`POST /api/v1/admin/users/{userId}/avatar/upload-url` выдаёт временную PUT-ссылку на аватар целевого
аккаунта. После PUT оператор выполняет `POST /api/v1/admin/users/{userId}/avatar/confirm` и получает 204.
Auth-service сверяет текущие роль `GLOBAL_ADMIN`, активную глобальную веб-сессию и `ADMIN_EMAIL_MFA`
перед выдачей ссылки, перед подтверждением и внутри транзакции публикации. Подтверждение использует
ту же сессию, оператора и цель. Административная замена разрешена при выключенном `AVATAR_UPLOAD`;
недоступность Root возвращает 503. PAT, OAuth и legacy-сессии не дают права на этот маршрут.

Доверенному gateway нужны два точных разрешения к `auth-service` на
`ru.taska.profile.v1.ProfileService/CreateAdminAvatarUploadUrl` с action `createAdminAvatarUploadUrl`
и `ru.taska.profile.v1.ProfileService/ConfirmAdminAvatarUpload` с action `confirmAdminAvatarUpload`.
Для обоих разрешений нужны kind `WEB_GLOBAL`, scope `account:write` и tenantMode `NONE`.
В classic это правило не активирует доверенный административный маршрут и не меняет чтение Root.
Обычная веб-сессия пользователя без роли администратора получает 403 `PERMISSION_DENIED`.
Для администратора без второго фактора проверка сессии возвращает 403 с `details.code=MFA_REQUIRED`.
Сценарий `scripts/harness/admin_email_mfa_e2e.py` проверяет выдачу сессии по коду из тестовой почты.
Сценарий `scripts/harness/account_avatar_e2e.py` использует отдельную MFA-фикстуру для проверки
привязки загрузки к сессии, роли и целевому аккаунту.
Сквозной сценарий `scripts/harness/admin_avatar_login_e2e.py` использует сессию, выданную
после ввода пароля и кода из локальной тестовой почты. Оператор заменяет аватар при выключенном
флаге, владелец видит загруженный файл, повтор сохраняет единственную запись аудита.
Запись `taska.avatar_admin_audit` с оператором, целевым аккаунтом, intent, request ID и временем
фиксируется вместе с новым аватаром. Повтор подтверждения текущего аватара не дублирует запись.

## Хранение и восстановление

Auth-service сохраняет upload intent до выдачи PUT URL, срок которого не превышает пяти минут.
Подтверждение проверяет владельца, срок, фактические размер и MIME, сигнатуру файла и SHA-256.
Только победитель записи staging version начинает копирование. Повтор после сбоя читает результат
копирования по метаданным того же intent. Если результат копирования отсутствует, клиент получает
отказ зависимости. Объект не публикуется, а по истечении intent можно начать новую загрузку.

Замена текущего аватара и запись на удаление старого объекта входят в одну транзакцию. Ссылка
готовится до commit. Фоновые задачи очищают временные и устаревшие ключи по сохранённому заданию,
в том числе после перезапуска. Физическая очистка начинается после завершения PUT-окна.

Локальная приёмка classic, native и административной замены с общим Root, PostgreSQL и S3:

```sh
python3 scripts/harness/account_avatar_e2e.py
python3 scripts/harness/admin_avatar_login_e2e.py
```

Для прерванного запуска используйте тот же скрипт с `--cleanup` и выданным им путём `state.json`.
