## ADDED Requirements

### Requirement: Внешние local-артефакты сохраняют provenance
Harness SHALL поддерживать явно выбранный приватный абсолютный каталог local-артефактов без изменения checkout в подписанном состоянии. Все каталоги SHALL сохранять проверку владельца, private mode и отсутствие symlink; Maven build lock SHALL быть общим с default store того же checkout. Изменяемое состояние SHALL не определять команды cleanup.

#### Scenario: Docker Desktop не экспортирует ignored target
- **WHEN** именованный local runner использует приватный системный временный каталог
- **THEN** runtime файлы доступны Docker, load/cleanup проверяют тот же подписанный checkout, RUN lock и ownership, а подмена state, другой store, symlink или public mode отклоняются
