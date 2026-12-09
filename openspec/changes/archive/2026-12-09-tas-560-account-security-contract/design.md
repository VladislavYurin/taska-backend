# Design

## Context

См. proposal.md. EmailChangeStore хранит идемпотентные JSON receipts; AccountDeletionStore сохраняет intent до remote fence. Tenant SQL владеет lifecycle prerequisites; notification-service владеет Telegram binding и конфигурацией доставки. Общий стенд остаётся classic.

## Goals / Non-Goals

Goals: различимые причины с сохранением транзакционных, identity и privacy границ. Non-Goals: новые каналы, frontend компенсации, erasure и shared-stage activation.

## Decisions

- Additive resends_remaining переносится через proto, receipts и REST. Cooldown округляется вверх до секунды из sent_at, истощение не имеет retry header. Ошибочные receipts сохраняют исходную диагностику без нового эффекта.
- VALIDATION_FAILED передаёт field и violation; gateway использует allowlist сообщений. Legacy причины без violation сохраняют INVALID_VALUE fallback. Passwordless stale proof получает самостоятельный 403. Пароль проверяется вне SQL transaction.
- Auth вычисляет policyReady из кольца, account-security dispatch и готовности хотя бы одного доступного канала. Notification сообщает готовность транспортной конфигурации, не доступность внешнего провайдера; runtime outage остаётся DEPENDENCY_UNAVAILABLE. Выбранный неготовый канал отклоняется до challenge/intent. Root SQL больше не выдаёт константную глобальную готовность.
- Все deletion 503 имеют outcome. Известная ошибка настройки до записи — NOT_APPLIED; неопределённые ошибки транспорта/commit и recovery — UNKNOWN. Принятый intent нельзя объявлять NOT_APPLIED или снимать fence из-за недоступности.
- В течение существующего proof TTL точный повтор возвращает операцию; тот же frozen bearer с изменённым code даёт ACCOUNT_DELETING. Другой bearer допускает конфликт только после проверки собственного активного actor; чужой/непроверяемый — 404. Это сохраняет защиту от enumeration.
- Новая SQL миграция заменяет только функцию prerequisites: PROVISIONING возвращает пустые resolutions, CANCEL_CREATION только paid AWAITING_PAYMENT/AUTO_CLOSED согласно текущему lifecycle handler.

## Risks / Trade-offs

- Смешанные версии proto → поля готовы только после обновления notification/auth/gateway; отсутствие readiness fail-closed.
- Неполная настройка → 503 POLICY_NOT_CONFIGURED без эффектов; инструкция активации указывает dispatch и SMTP.
- Неоднозначный remote ответ → durable intent и прежние правила recovery сохранены; outcome UNKNOWN не обещает rollback.

## Migration Plan

Аддитивная tenant миграция сохраняет grants, SECURITY DEFINER и данные. Обновить сервисы согласованно; downgrade приложения не требует отката данных, но возвращает старую диагностику. Использовать собственные локальные PostgreSQL/mTLS/SMTP фикстуры, затем актуальное CI/AI review и повтор E2E перед merge.
