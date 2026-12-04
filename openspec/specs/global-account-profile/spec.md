# global-account-profile Specification

## Purpose
Сохранять единое имя глобального аккаунта во всех компаниях с текущей авторизацией, совместимой длиной и отдельной внутренней версией профиля.

## Requirements

### Requirement: Единый профиль изменяется только своим web actor
Система SHALL разрешать PATCH собственного имени из текущей WEB_GLOBAL или WEB_TENANT сессии, сохранять одно значение в auth-service и не менять membership, права и auth_version. PAT/OAuth SHALL получать PERMISSION_DENIED с details.reason SESSION_REQUIRED при изменении через REST или signed RPC. Payload чужого actor SHALL отклоняться независимо от TENANT_ADMIN/GLOBAL_ADMIN строки роли.

#### Scenario: Изменение в компании A видно в B
- **WHEN** текущий web actor меняет своё имя в A
- **THEN** чтение в A/B и глобальной сессии показывает нормализованное имя, а версии членств и полномочий сохраняются

#### Scenario: Отказ не меняет профиль
- **WHEN** PAT/OAuth пытается изменить имя либо signed RPC указывает чужого actor
- **THEN** отказ не меняет имя, profile_version и membership

### Requirement: Чтение сохраняет scope и изоляцию
Чтение профиля SHALL использовать read/account:read и действующую owner/directory авторизацию; разрешение чтения PAT/OAuth SHALL не разрешать запись или обход tenant membership.

#### Scenario: Read credential и directory scope
- **WHEN** действующий PAT/OAuth читает свой профиль либо доступный tenant directory
- **THEN** чтение разрешено по scope, чужой tenant и отозванные полномочия не получают данные

#### Scenario: Classic PAT lookup
- **WHEN** действующий classic PAT со scope read читает собственный профиль
- **THEN** lookup использует реальную token/grant схему и возвращает профиль без 500; tenant-bound PAT не превращается в глобальный credential

### Requirement: Длина, версии и атомарность профиля
Нормализованное имя SHALL содержать 1–128 Unicode code points по DisplayNames. REST/blueprint member displayName SHALL вмещать весь диапазон. Добавочная миграция SHALL сохранить существующие имена. Внутренняя profile_version SHALL увеличиваться атомарно только при изменении имени; повтор того же значения SHALL не создавать изменение. Публичный ответ SHALL не требовать нового поля версии или RPC после записи.

#### Scenario: Границы и сохранность
- **WHEN** переданы 128 Unicode code points либо 129, пробелы или управляющий символ
- **THEN** допустимое имя сохраняется, недопустимое отклоняется без изменения состояния; схема чтения вмещает принятое значение

#### Scenario: Повтор и конкуренция
- **WHEN** повторено прежнее значение либо конкурентно записываются два разных имени
- **THEN** повтор сохраняет версию; конкурентные изменения сериализуются строкой аккаунта и не теряют increments profile_version, не меняя auth_version
