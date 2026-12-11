## Context
Evaluator TAS-360 уже знает бизнес-bypass, но adapters, session selection и quota reads требуют membership. Существующие частные административные пути сохраняются.
## Goals / Non-Goals
Поддерживаемые tenant-операции работают для актуального GA после MFA без membership. Не реализуются будущие бизнес-операции, административная выдача grants TAS-499 или generic admin queries TAS-346.
## Decisions
Административная tenant session явно помечается в durable auth state и подписанном credential; primary на каждом вызове проверяет текущую роль, MFA, session/account generation и выбранный tenant. Роль из payload не является разрешением. Нормальные tenant sessions сохраняют membership generation.
Общий primary facts adapter различает ordinary membership и проверенное административное разрешение. Бизнес-ограничения обходятся, integrity/If-Match/idempotency/физическое состояние ресурса сохраняются. Quota reservations/usage не подменяются и не увеличивают тарифный лимит.
Каждое административное действие хранит реального actor, tenant/resource, operation/result и признаки bypass в существующем доменном аудите; выбор компании/каталог получают отдельный аудит без credentials.
## Risks / Trade-offs
Изменение общей авторизации требует негативных тестов и mTLS E2E; отсутствующие trust edges дают fail closed. Новый миграционный marker совместим с существующими обычными sessions.
## Migration Plan
Аддитивные миграции, никакого массового membership или повышения ролей. Включение только существующим native-флагом; shared stage вручную не меняется.
## Open Questions
Нет.
