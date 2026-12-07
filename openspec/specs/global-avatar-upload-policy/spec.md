# global-avatar-upload-policy Specification

## Purpose

Зафиксировать принятое в TAS-550 бизнес-правило загрузки общего аватара при переключении AVATAR_UPLOAD, сохранения активного изображения и срока временного intent. Реализация и доказательство runtime остаются в TAS-366.

## Requirements

### Requirement: Current avatar flag gates both admission and confirmation
Для обычного авторизованного web actor система SHALL проверять текущий AVATAR_UPLOAD на upload-url и confirm, включая повторы и ранее выданные URL. При off система SHALL возвращать 403 CAPABILITY_DISABLED с указанием AVATAR_UPLOAD до публикации/замены. Система SHALL сохранять текущий аватар, profile version и tenant quotas. Существующее исключение GLOBAL_ADMIN SHALL применяться только по проверенному административному каналу TAS-366, не по одной строке роли.

#### Scenario: Flag turns off after URL issuance
- **WHEN** обычный actor получил URL при on, загрузил временный файл, а до confirm флаг стал off
- **THEN** confirm и его повтор получают 403 CAPABILITY_DISABLED, новый avatar generation не публикуется, прежнее изображение доступно по прежней авторизации

#### Scenario: Already completed confirmation is retried while off
- **WHEN** confirm успешно завершился до off и затем повторён при off
- **THEN** повтор отклонён, но уже опубликованный аватар не откатывается, не дублируется и не удаляется

#### Scenario: Retry is checked against the current flag
- **WHEN** повтор confirm проверяется при on либо повторный запрос проверяется уже при off
- **THEN** при on сохраняется обычный идемпотентный успех без второй публикации, а при off применяется отказ; переключение флага не меняет задним числом уже отправленный ответ

#### Scenario: Role does not replace administrative authority
- **WHEN** TENANT_ADMIN либо неподтверждённая строка GLOBAL_ADMIN пытается обойти off или изменить чужой аватар
- **THEN** действуют обычный запрет и ownership/session rules; существующее административное исключение требует отдельного проверенного контекста

### Requirement: Pending avatar intent keeps its original lifetime
Отказ по off SHALL сохранять исходный TTL pending intent без продления и без превращения временного объекта в active avatar. По TTL система SHALL делать intent непригодным для confirm и выполнять durable cleanup только его временных объектов. Общий аватар и tenant quota SHALL оставаться нетронутыми.

#### Scenario: Flag is re-enabled before expiry
- **WHEN** флаг снова on, intent не истёк и все актуальные identity/ownership/content/version проверки проходят
- **THEN** обычный confirm может завершить тот же intent; сама смена флага не создаёт нового разрешения и не продлевает TTL

#### Scenario: Flag is re-enabled after expiry or cleanup
- **WHEN** intent истёк либо очищен, а флаг снова on
- **THEN** старый confirm отклоняется без восстановления объекта; для новой попытки нужен новый upload intent

#### Scenario: Storage cleanup is temporarily unavailable
- **WHEN** TTL истёк, но удаление временного объекта из storage временно не удалось
- **THEN** intent остаётся непригодным для публикации, durable cleanup повторяется, действующий аватар сохраняется

### Requirement: Avatar policy stays separate from attachment completion
Правило finish для ранее принятого attachment intent SHALL не распространяться на global avatar. Этот change SHALL изменять только принятые требования и приёмку; authoritative REST/proto/DB и runtime меняются в TAS-366 с проверкой gateway/auth/storage потребителей.

#### Scenario: Documentation-only decision
- **WHEN** TAS-550 слита
- **THEN** решение передано в TAS-366, но native avatar policy и её E2E не считаются реализованными или развёрнутыми по одному docs PR
