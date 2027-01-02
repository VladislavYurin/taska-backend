# Design

## Context

Мотивация — в proposal.md. BillingProfiles.load и replay возвращают ABORTED с details.code=OWNERSHIP_TRANSFER_PENDING, не возвращая buyer. GatewayErrorHandler в trusted-контуре поднимает этот code наверх, RestErrorMapper оставляет HTTP 409. В legacy code остаётся ABORTED. VERSION_CONFLICT в trusted-контуре имеет прежний 412, IDEMPOTENCY_CONFLICT — 409.

## Goals / Non-Goals

Совместимый контракт существующего отказа; неизменность buyer/version/receipts на отказе и актуальные права после завершения передачи. Не менять глобальный ErrorResponse, схему buyer, административную модель или финансовую операцию.

## Decisions

- Только ответы 409 GET/PUT billing/profile получают собственное описание и примеры обеих media types с прежним RestErrorResponse и X-Request-Id. PUT сохраняет IDEMPOTENCY_CONFLICT; VERSION_CONFLICT остаётся в 412 trusted / 409 legacy.
- ErrorCodeDto сохраняет весь упорядоченный baseline blueprint и получает одно явное дополнение OWNERSHIP_TRANSFER_PENDING. CapabilityDenialCode остаётся точной копией baseline: финансовый fence не является новым capability denial. Существующий тест проверяет точный baseline плюс единственное дополнение, а не произвольное расширение.
- Локальный E2E использует четыре packaged сервиса, собственные Root, authority и PostgreSQL. Незавершённый финансовый fence задаётся только в собственной фикстуре. Затем он снимается и выполняется настоящая передача владения для проверки новых прав. Синтетическое платное покрытие не является проверкой PSP.
- Контрактные проверки сравнивают опубликованный JSON с YAML. HTTP-тесты проверяют trusted/legacy, версии, доступ и обезличенные примеры; E2E доказывает интеграцию и сохранность состояния.

## Risks / Trade-offs

- У старой OpenSpec записано фиксированное число baseline-кодов → требование уточняется по текущему blueprint, без изменения самого blueprint или CapabilityDenialCode.
- Локальная графовая приёмка требует Docker/Root → проверять readiness, текущие JAR и cleanup; недоступность отмечать отдельно от успеха unit tests.

## Migration Plan

Изменение контракта описательное с добавлением существующего runtime-кода. Откат — предыдущая версия YAML. Deployment и merge не разрешены.
