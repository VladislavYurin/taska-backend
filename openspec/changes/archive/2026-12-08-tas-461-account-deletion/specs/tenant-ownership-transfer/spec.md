# Spec Delta

## ADDED Requirements

### Requirement: Новый владелец имеет открытый account admission
Перед tenant lock transfer SHALL брать global user guards текущего и нового владельца в стабильном UUID порядке. Target с ADMISSION_CLOSED/REMOVING_MEMBERSHIPS/COMPLETED SHALL не получать ownership даже при ещё ACTIVE membership. Отказ SHALL сохранять owner/roles/history/receipt без частичного изменения.

#### Scenario: Transfer конкурирует с account deletion
- **WHEN** новый owner одновременно закрывает account admission
- **THEN** либо transfer завершён раньше и deletion видит ownership, либо transfer отклонён; удалённый аккаунт не становится owner
