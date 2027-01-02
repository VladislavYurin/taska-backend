# Design

## Context

Мотивация и область — в proposal.md. SubscriptionRefunds.text использует String.isBlank, String.length и Character.isISOControl. ApiContractController публикует YAML как JSON; GatewayErrorHandler сохраняет INVALID_ARGUMENT в legacy и возвращает VALIDATION_FAILED в trusted-контуре.

## Goals / Non-Goals

Точно отразить существующее правило и сохранить DTO/совместимость. Не менять платёжный процесс, административный reason или общий ErrorResponse.

## Decisions

- Описание reason указывает blank по Java Character.isWhitespace, лимит UTF-16 и диапазоны U+0000–U+001F/U+007F–U+009F. Нового pattern нет: Java isBlank и клиентские regex whitespace отличаются (например NBSP), а простая проверка окончания строки может пропустить LF.
- Локальный ответ 400 сохраняет обе media types и схему RestErrorResponse, добавляя примеры trusted/legacy без исходного reason. Поля и прежние response codes сохраняются.
- Проверка публикации выполняет реальные HTTP GET к локальному gateway. Приватный валидатор проверяется через reflection без изменения production visibility; это проверка действующего правила, а не финансовый E2E. Отдельно проверяется транспорт доменной ошибки в gateway и существующий допустимый HTTP запрос возврата.

## Risks / Trade-offs

- Unicode length в OpenAPI и Java различается → прежние min/max сохраняются, UTF-16 явно описан, supplementary symbols включены в тесты.
- Reflection зависит от имени приватного метода → ограничено тестом контракта; финансовая логика и доступ к БД не требуются.
- Полный финансовый E2E не нужен для описательного изменения → локальная HTTP публикация и регрессия существующего клиента проверяются явно, стенд не используется.

## Migration Plan

Изменение только описательное; применение и откат — версия OpenAPI. Merge/deployment не входят в поручение.
