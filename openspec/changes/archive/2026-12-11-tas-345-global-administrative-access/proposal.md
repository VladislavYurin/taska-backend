## Why
GLOBAL_ADMIN после MFA всё ещё не может полноценно работать в выбранной чужой компании: membership-bound adapters и quota reads отклоняют часть поддерживаемых операций.
## What Changes
Единое текущее административное разрешение для существующих доменных операций. Административный выбор компании без membership, ограниченный tenant target в подписанной сессии, каталог компаний, общий primary guard, сохранение quota accounting, integrity и локального аудита.
## Capabilities
### New Capabilities
- `global-administrative-access`: текущий административный доступ к выбранной компании.
### Modified Capabilities
## Impact
Auth/gateway, общие факты/transport, project/issue/workflow/tenant adapters и квоты. Выдача admin PAT/OAuth grants остаётся TAS-499; такие неподдерживаемые credentials отклоняются.
