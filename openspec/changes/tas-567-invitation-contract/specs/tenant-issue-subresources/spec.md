## MODIFIED Requirements

### Requirement: Author privacy and ownership

Система SHALL брать автора из verified actor и не раскрывать прежний профиль удалённого автора.

#### Scenario: Deleted author

- **WHEN** актуальный профиль автора комментария или записи времени отсутствует в результате чтения
- **THEN** сохраняются authorUserId и текст, без профиля и предположений о причине отсутствия

#### Scenario: Foreign author mutation

- **WHEN** обычный участник изменяет чужой комментарий или worklog без manage-worklog права
- **THEN** операция отклоняется без записи
