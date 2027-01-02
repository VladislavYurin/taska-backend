## MODIFIED Requirements

### Requirement: Единый перечень кодов
Система SHALL сохранять весь базовый перечень blueprint в ErrorCodeDto и CapabilityDenialCode. ErrorCodeDto SHALL дополнительно публиковать действующий runtime-код OWNERSHIP_TRANSFER_PENDING для конфликта профиля покупателя; CapabilityDenialCode SHALL сохранять базовый перечень без этого дополнения.

#### Scenario: Сопоставление OpenAPI и blueprint
- **WHEN** клиент анализирует обе схемы OpenAPI
- **THEN** CapabilityDenialCode точно соответствует текущему базовому перечню blueprint, а ErrorCodeDto содержит тот же перечень и единственное дополнение OWNERSHIP_TRANSFER_PENDING

## ADDED Requirements

### Requirement: Конфликт профиля покупателя при передаче владения
Контракт GET/PUT billing/profile SHALL описывать HTTP 409 при незавершённой передаче владения: details.code=OWNERSHIP_TRANSFER_PENDING, trusted code с тем же значением и legacy code=ABORTED. Пример SHALL не содержать buyer. Отказы SHALL сохранять профиль, версию и receipts. Другие статусы, конфликты и права SHALL оставаться прежними.

#### Scenario: Незавершённая передача
- **WHEN** действующий владелец читает или меняет профиль во время финансового fence передачи
- **THEN** gateway возвращает 409 с документированным кодом, не раскрывает buyer и не меняет профиль, версию или receipts

#### Scenario: Завершённая передача
- **WHEN** передача владения успешно завершена
- **THEN** прежний владелец теряет доступ к buyer, новый владелец может читать и менять профиль по актуальной версии

#### Scenario: Другие конфликты
- **WHEN** владелец использует устаревшую версию или повторяет ключ с иным содержимым
- **THEN** сохраняются VERSION_CONFLICT и IDEMPOTENCY_CONFLICT с прежними HTTP-статусами

#### Scenario: Публикация
- **WHEN** клиент читает /v3/api-docs и /openapi.yml
- **THEN** оба контракта одинаковы, код присутствует в ErrorCodeDto, а 409 GET/PUT описан без изменений несвязанных операций и схем
