# Spec Delta

## ADDED Requirements

### Requirement: Подтверждение удаления выбирает один глобальный канал
DELETE_ACCOUNT SHALL доставляться только от auth-service через opaque source identity. EMAIL SHALL использовать зафиксированный verified contact; TELEGRAM SHALL использовать ранее привязанный глобальный destination с текущей binding version и bot. Перед отправкой SHALL проверяться source/current binding; смена или отвязка SHALL подавлять старое назначение без fallback. Ordinary preferences SHALL не блокировать private code. Telegram SHALL сохранять общую bot rate limit и bounded send deadline.

#### Scenario: Отвязка и обычный opt-out
- **WHEN** ordinary notifications выключены, но private code ожидает отправки, либо Telegram отвязан перед worker
- **THEN** opted-out private отправка допустима только на всё ещё актуальное назначение; отвязанная отменяется без email fallback и без утечки кода
