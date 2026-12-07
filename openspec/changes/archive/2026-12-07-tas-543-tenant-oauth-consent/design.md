## Context

См. proposal.md. Pending authorization хранит oauth-server; grant approval и текущую tenant session — auth-service. Текущий OAuthIntrospectionClient уже использует защищённый private HTTP transport с отдельным service credential, таймаутом и запретом redirect. Consent остаётся на AS origin с CSRF. UI-команда реализует /connect отдельно.

## Goals / Non-Goals

Не расходовать approval при неверном аккаунте или подменённых параметрах. Не переносить финальное согласие в приложение и не менять tenant у готового подключения. Shared native activation и внешние provider credentials не входят в работу.

## Decisions

- Добавить private lookup по SHA-256 state через существующее auth → AS соединение. Ответ выводится из действующего pending authorization, его зарегистрированного клиента и разрешённого redirect. Индекс digest добавляется новой миграцией. Альтернатива — подписанный handoff ticket — потребовала бы нового ключа и передачи дополнительного bearer значения через frontend.
- Проверить current tenant web actor и pending actor до grants.approve; client/scopes получить от AS. Lookup выполняется до транзакции auth; транзакция повторно проверяет session/membership и сохраняет существующие idempotency/one-request constraints. Отмена между lookup и claim безопасно отказывает при финальном Allow.
- Публичный payload ограничен tenantId/authorizationRequestId. Старые proto поля сохраняются для wire compatibility, но не становятся authority; несовпадающие переданные legacy значения отвергаются. REST ответ остаётся grantId/tenantId/relative redirectPath.
- Consent metadata содержит настроенный абсолютный HTTPS connect_uri и tenant_required. Страница кодирует значения query, never fragment; cancelled показывает Deny и Choose company. Возврат с grant не вызывает авто-submit. Company display name допускает null и предусмотренный fallback; имя из query не считается доверенным.
- Просмотр pending grant через private identity RPC не вызывает claim; он проверяет account/client/state/expiry. Claim выполняется только при Allow. Новый RPC additive, старые потребители сохраняют совместимость.
- Оба native OAuth флага выключены по умолчанию. Настройка connect_uri валидируется при native activation; secret/config значения в диагностику не попадают.

## Risks / Trade-offs

- Дополнительный private lookup недоступен → 503 без записи approval; нет fail-open.
- Состояние может измениться между сервисами → финальный claim повторно проверяет binding; собственные транзакции сохраняются, распределённой транзакции нет.
- Название компании может отсутствовать → карточка честно показывает «in the company you chose», tenant binding проверяется независимо от подписи.
- Изменение REST payload затрагивает TAS-544 → authoritative OpenAPI и blueprint обновляются вместе, решение записывается в Jira.

## Migration Plan

Применить additive digest index и internal RPC, развернуть совместимые auth/AS/gateway, настроить точный connect_uri, затем совместно включать флаги только в согласованной среде. Rollback отключает оба флага; миграция и immutable bindings остаются. Собственный E2E не считается проверкой shared stage или claude.ai production client.
