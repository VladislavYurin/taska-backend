## Purpose
Сохранять единый аватар глобального аккаунта с текущей авторизацией, доказанным server-issued upload, атомарной публикацией и восстановимой очисткой вне квот компаний.

## ADDED Requirements
### Requirement: Запись аватара требует собственной web-сессии
Upload-url, confirm и delete SHALL принимать только собственную WEB_GLOBAL/WEB_TENANT сессию. PAT/OAuth SHALL получать 403 PERMISSION_DENIED с details.reason SESSION_REQUIRED до изменения DB/S3. Чужой actor SHALL отклоняться независимо от строки роли TENANT_ADMIN/GLOBAL_ADMIN.

#### Scenario: Интеграционный credential не меняет аватар
- **WHEN** PAT/OAuth вызывает любой маршрут записи
- **THEN** отказ содержит SESSION_REQUIRED, текущий аватар, manifests и storage сохраняются

### Requirement: Отдельный типизированный лимит и доступность
Новая загрузка SHALL использовать отдельный avatar maxSizeBytes с начальным значением 2000000 и только разрешённые image/jpeg, image/png, image/webp. Уменьшение настройки SHALL не менять общий attachment limit и не удалять существующие аватары.

#### Scenario: Граница declared и actual размера
- **WHEN** переданы допустимые 2000000 bytes либо 2000001, недопустимый MIME или фактический файл отличается от объявленного
- **THEN** допустимое значение проходит остальные guards; недопустимое отклоняется до замены, с причиной и maxSizeBytes для превышения, старый аватар и tenant quota сохраняются

### Requirement: Доступность читается из current source
Upload-url, confirm и повтор confirm SHALL проверять текущий AVATAR_UPLOAD через PlatformConfigurationSnapshotCache. GET профиля SHALL показывать allowed, disabledFlags, maxSizeBytes, contentTypes и unavailable; неизвестное значение SHALL не превращаться в разрешение. Flag-off SHALL не закрывать чтение существующего аватара.

#### Scenario: Общий флаг в classic и native
- **WHEN** classic подключён к Root по служебному mTLS/JWS-маршруту чтения снимка конфигурации
- **THEN** classic и native читают одно актуальное значение AVATAR_UPLOAD; чтение не требует включения native-контекста в classic Gateway или auth-service

#### Scenario: Новая загрузка при flag-off или потере источника
- **WHEN** AVATAR_UPLOAD выключен либо его current source недоступен
- **THEN** новый upload-url не выдаётся, profile read сохраняет существующий аватар и различает disabled от unavailable

#### Scenario: Флаг меняется после выдачи ссылки
- **WHEN** intent выдан при on, а confirm или его повтор пришёл при off
- **THEN** возвращается 403 CAPABILITY_DISABLED с AVATAR_UPLOAD, текущий аватар и срок intent сохраняются; после on можно подтвердить ещё действующую загрузку

### Requirement: Только сохранённый upload manifest публикует файл
Auth-service SHALL хранить глобальный account-bound manifest, ограниченное PUT окно до 5min и intent TTL 15min. Confirm SHALL проверять owner, accepted payload, конкретную staging version, фактические bytes/MIME/content/sha256; публикация SHALL использовать server-copy в immutable final version. Неизвестный или чужой ключ SHALL давать 404 без замены. Повтор SHALL не создавать второй current avatar или повторную copy неизвестного исхода.

#### Scenario: Late PUT и повтор confirm
- **WHEN** staging перезаписан после pin либо confirm повторён/выполнен конкурентно
- **THEN** current avatar ссылается на проверенную immutable version; current row и принятие операции единственны

### Requirement: Замена и удаление имеют durable исход
Current avatar и durable retirement предыдущего manifest SHALL фиксироваться одной auth transaction без сетевых вызовов. Response после commit SHALL не зависеть от S3 signing/deletion. Cleanup/expiry SHALL использовать только собственные manifests, generation/lease fences и сохранённые версии; сбой S3 SHALL оставлять повторяемое задание. Старый confirm SHALL не восстанавливать ресурс после более новой замены/delete.

#### Scenario: Сбой после copy и отказ удаления S3
- **WHEN** процесс прерван между copy и commit либо S3 не удаляет retired объект
- **THEN** recovery обнаруживает тот же объект по durable intent, не удаляет current generation и повторяет только собственную cleanup; ошибка до commit сохраняет старый current avatar

### Requirement: Чтение учитывает текущую видимость аккаунта
Directory/own avatar SHALL проверять текущие actor/membership и pointer/version. Совместимое поле downloadUrl SHALL сохранять пригодность для отображения браузером; ссылка подписывается на конкретную опубликованную версию после проверки видимости. Старые сохранённые аватары SHALL оставаться читаемыми в разрешённом контексте. Avatar DB/S3 lifecycle SHALL не изменять tenant storage usage и не зависеть от удаления одной компании.

#### Scenario: Компании A/B и отзыв доступа
- **WHEN** аккаунт заменяет аватар в A и читает в B либо теряет directory membership
- **THEN** разрешённые A/B чтения видят одну generation, отозванный/чужой доступ не получает новую ссылку, tenant counters не меняются

#### Scenario: Неполная проверка членства при чтении аватара
- **WHEN** ответ BatchValidateMemberships неполон, нарушает порядок UUID или содержит сведения о другой компании либо другом аккаунте
- **THEN** поиск и чтение чужого аватара завершаются ошибкой недоступности до выдачи профиля и подписанной ссылки
