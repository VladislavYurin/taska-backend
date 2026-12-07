## ADDED Requirements

### Requirement: Публичный срок загрузки соответствует producer
Система SHALL возвращать обязательное целое expiresInSeconds в успешном REST upload-url из фактического expires_in producer в classic и native профилях без изменения лимитов, ACL и семантики повторов.

#### Scenario: Classic presigned загрузка
- **WHEN** classic storage выдаёт ссылку с определённым сроком
- **THEN** RPC и REST передают этот срок без подмены значением по умолчанию

#### Scenario: Native presigned загрузка и повтор
- **WHEN** native producer выдаёт или повторно возвращает upload-url
- **THEN** REST сохраняет срок producer и существующий objectKey при идемпотентном повторе

#### Scenario: Отказ не создаёт загрузку
- **WHEN** размер или MIME запрещён текущим профилем
- **THEN** прежний отказ и сохранность состояния не изменяются
