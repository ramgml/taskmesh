# Предложения по доведению TaskMesh

- **Статус:** предложения и backlog. Документ не нормативный и не меняет [SPEC.md](SPEC.md).
- **Дата:** 2026-12-13.
- **Источники:** [SPEC.md](SPEC.md), [DECISIONS.md](DECISIONS.md), [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), [OBSERVER_IMPLEMENTATION_PLAN.md](OBSERVER_IMPLEMENTATION_PLAN.md).

## 1. Снимок состояния

- `main` = `961174d`; влит `OBS-IMP-006`.
- `OBS-IMP-007` находится в ветке `imp-obs-imp-007-dispatch`, HEAD `1409eda`, не влит. Коммиты: `6b60554`, `b787e5f`, `1409eda`.
- В `main` есть `OBS-IMP-001…006`. Dispatch lifecycle (claim, heartbeat, release, complete) в `main` отсутствует.
- Read API и delivery-контур готовы в `main`; dispatch-контур реализован только в ветке `imp-obs-imp-007-dispatch`.
- `OBS-IMP-008` и `OBS-IMP-009` не начаты.

Основной MVP TaskMesh имеет зелёные серверные и PostgreSQL-проверки ([ACC_TRACEABILITY.md](ACC_TRACEABILITY.md)), но часть ACC остаётся частично проверенной или зависит от внешнего контура.

## 2. Оценка по областям

| Область | Оценка | Состояние |
|---|---|---|
| Ядро TaskMesh | 8/10 | функционально зрелый MVP |
| Надёжность ownership и concurrency | 8.5/10 | сильная сторона |
| REST/MCP архитектура | 8/10 | общий service layer |
| Git handoff и rework | 7.5/10 | серверная часть сильная, внешние проверки неполные |
| Deployment и recovery | 6/10 | базовые скрипты, не production-grade |
| Наблюдаемость | 5.5/10 | логи и health есть, метрик и alerting недостаточно |
| Observer | 6.5/10 | read API и deliveries готовы; dispatch в невлитой ветке; deploy и acceptance отсутствуют |
| Полная OpenCode-интеграция | 3/10 | plugin, TUI и coordinator не реализованы |

Вывод: ядро пригодно к контролируемому MVP-стенду. Оно не пригодно к безусловному production rollout и не закрывает полный OpenCode workflow.

## 3. Что сделано хорошо

- **PostgreSQL как единственный источник истины.** Ownership и переходы состояний выполняются в БД, а не в памяти процесса. Логика claim и fencing находится в `internal/service/claim/service.go`, схема — в `migrations/00001_mvp_schema.sql`.
- **Единый service layer для REST и MCP.** Оба транспорта собираются в `cmd/taskmesh-server/main.go` и используют общий слой: `internal/httpapi`, `internal/mcpserver`. Расхождение поведения между транспортами ограничено.
- **Идемпотентность и replay.** Повторные запросы и восстановление после потери ответа опираются на хранилище: `internal/store/postgres/idempotency.go`.
- **Git handoff.** Контракт передачи кода вынесен в отдельный пакет `internal/service/githandoff/`: continuation, полные base/head SHA и result refs.
- **Observer отделён от ядра.** Решение зафиксировано в [DECISIONS.md](DECISIONS.md) D19. Сервис читает TaskMesh только через read-only views, живёт в `internal/observer/` и не входит в обязательные профили.
- **Реальные PostgreSQL concurrency-тесты.** Гонки claim, takeover и смежные сценарии проверяются на живой БД в `tests/acceptance` и `tests/observer`, а не только на mocks.

## 4. Пробелы

### 4.1. Миграции при старте

`deploy/entrypoint.sh` выполняет `taskmesh-admin migrate` при запуске API, если задан DSN. [SPEC.md](SPEC.md) §27 требует отдельного контролируемого шага.

Риски:

- одновременные миграции при нескольких репликах;
- автоматическое изменение схемы при каждом деплое;
- необратимость отката: старый бинарь запускается на новой схеме.

Предложение: вынести миграции в отдельный deploy-шаг и убрать их из entrypoint.

### 4.2. Backup и restore

`scripts/backup.sh` снимает dump БД и tar артефактов раздельно. `manifest.json` фиксирует оба файла, но не согласованность содержимого.

Последствия:

- возможная рассинхронизация БД и артефактов;
- `artifacts.storage_path` хранит абсолютные пути;
- `scripts/restore.sh` не создаёт целевую БД: `pg_restore` работает с уже существующей базой.

Предложение:

- делать согласованный снимок БД и артефактов;
- после restore проверять ссылки и SHA артефактов;
- восстанавливать DB-роли, которые `pg_dump` не содержит;
- проводить регулярный restore drill.

### 4.3. Наблюдаемость

Есть:

- structured logs;
- `/healthz` и `/readyz`;
- `taskmesh-admin tasks` и `taskmesh-admin stale`;
- `scripts/watch.sh`.

Нет метрик и алертов по:

- active runs;
- expired leases;
- takeover;
- latency;
- pool saturation;
- artifact volume;
- event lag;
- observer poll lag;
- pending и superseded deliveries;
- backup age.

### 4.4. Observer

Замечания ревью `OBS-IMP-007` (medium):

- git-less reviewed run всегда даёт `stale_revision`;
- `expireIfNeeded` коммитит транзакцию вызывающего кода;
- после трёх serialization-conflict возможен generic `internal_error` вместо `already_claimed`.

Нет production deployment: `deploy/taskmesh-observer.service`, Caddy vhost, env example и metrics отсутствуют. Нет `OBS-IMP-008` и `OBS-IMP-009`.

Нет contract-теста путей `api/observer.openapi.yaml` против маршрутов. Dispatch-тесты идут через superuser-пул, а не под runtime-ролью.

### 4.5. Внешний контур

Не подтверждены:

- Qwen Code через Remote MCP и stdio;
- GitHub handoff;
- полный restore drill на чистом контуре;
- compatibility report с точными версиями клиентов.

### 4.6. Клиентская часть OpenCode

Plugin, TUI, follow binding, review coordinator и reviewer subagent не реализованы. Они прямо исключены из [OBSERVER_IMPLEMENTATION_PLAN.md](OBSERVER_IMPLEMENTATION_PLAN.md) §1.2 и §8. Без них полная приёмка OBS-SPEC-001 не закрывается.

### 4.7. Ограничения модели

- Rate limit работает в памяти процесса (`cmd/taskmesh-server/main.go`); глобального лимита между репликами нет.
- Artifact volume локальный.
- `observer_events` и `observer_idempotency` растут без TTL. Это соответствует D17 в [DECISIONS.md](DECISIONS.md) и не решается простым TTL-удалением: очистка нарушит replay и cursor guarantees. Нужна отдельная политика архивации.

### 4.8. Круглосуточная многомашинная фабрика

Актуально на 2026-12-15.

Схема работы:

- Локальный агент в любой среде (opencode, pi, claude code, Verstak) сам решает, выполнить задачу локально или поставить её в TaskMesh.
- Локальный агент работает как универсальный клиент через MCP/REST и не требует `taskmesh-runner`.
- Удалённые машины работают под `taskmesh-runner`, потому что человек не видит их шаги.
- Новая удалённая машина подключается отдельным токеном и раннером. Сервер TaskMesh не меняют.

Пробелы и предложения:

1. **Разделение политик.** Managed-раннер запрашивает только задачи `managed` (`internal/runner/agent.go`), а универсальный агент может взять только `any`. Одна задача не может быть доступна и удалённому раннеру, и локальному агенту. Если это нужно, требуется настройка политик claim у раннера или отдельная доработка. Сейчас схема работает с двумя типами задач: `managed` для удалённых машин и `any` для локального агента.
2. **Исполнители для других сред.** В репозитории есть `deploy/runner/executor-pi.sh` и пример `executor.example.sh`. Для opencode, claude code и других harness нужна обёртка с тем же контрактом stdin/stdout. Готовых обёрток нет.
3. **Очистка рабочих каталогов.** Раннер сохраняет каталог упавшей задачи для диагностики. Автоматической очистки и лимита хранения нет. При длительной эксплуатации каталоги и артефакты занимают диск. Нужна политика хранения и команда или скрипт очистки.
4. **Изоляция и завершение процессов.** В части развёртываний используется `isolation: none`. В backlog уже записана проверка лимитов ресурсов, отмены, `lease_lost` и доступа к credentials. Дополнительно нужен контроль дочерних процессов после задачи и остановки раннера: на стенде наблюдались оставшиеся node-процессы.
5. **Несколько машин и выбор узла.** Маршрутизация доступна только через `capabilities` identity. Пулов, весов и квот по машинам нет. Один процесс раннера исполняет одну задачу; параллельность на узле задаётся числом процессов или systemd-юнитов. Нужно документировать раскладку и при необходимости добавить явные пулы или лимиты.
6. **Обновление раннеров.** Нет автоматической проверки соответствия версии раннера и сервера. Старый бинарь может долго работать после исправления. Нужна процедура сверки версии при обновлении и контроль в мониторинге.
7. **Наблюдение и уведомления.** Для ночной работы нужны оповещения по `stale`, упавшим задачам, недоступным раннерам и очереди; см. 4.3 и 4.4. Без observer или отдельного монитора оператор узнает о сбое только утром.
8. **Проверка результата.** Автоматического ревью и merge нет по замыслу. Для фабрики нужен отдельный оператор или локальный агент с `operator`-токеном. Он проверяет ветки результатов и принимает `task_review`.

## 5. Приоритеты

### P0 — до production-релиза

1. Закрыть три medium-замечания `OBS-IMP-007`.
2. Принять решение по нижней границе `TASKMESH_OBSERVER_CLAIM_TTL`. Если остаётся `1m`, провести отдельную ревизию OBS-SPEC-001 и обновить STORE-017; иначе вернуть минимальное значение к `> 0`.
3. Согласовать `deploy/entrypoint.sh` со [SPEC.md](SPEC.md) §27.
4. `OBS-IMP-008`: systemd, Caddy, env, metrics RET-003, recovery runbook, backup/restore observer; проверить и включить readiness в deployment-конфигурацию и acceptance-проверку.
5. `OBS-IMP-009`: observer acceptance, traceability, baseline regression gate.
6. Contract-тест `api/observer.openapi.yaml` против маршрутов.

### P1 — перед длительной эксплуатацией

1. Compatibility matrix OpenCode/Qwen/HTTP.
2. GitHub и SourceCraft в чистом reviewer workflow.
3. Restore drill на чистом контуре.
4. Alerting: dashboards, thresholds и оповещения по метрикам: expired leases, active runs, observer lag, pending deliveries, диск, backup age, 5xx, PostgreSQL saturation.
5. Проверка прав systemd, env-файлов, artifact volume, Unix socket.
6. Capacity limits и политика роста observer-хранилища.

### P2 — полноценный пользовательский продукт

1. OpenCode V2 plugin.
2. TUI inbox и follow binding.
3. Review coordinator.
4. Reviewer subagent и отдельные credentials.
5. Hardening managed runner.
6. При необходимости: S3, OIDC, глобальный rate limit, multi-replica, shared artifacts, scheduling, side-effect executor.

### Разовые операции тестового окружения

Удалить временную БД `tm_obs_binmig` (`DROP DATABASE tm_obs_binmig WITH (FORCE);`). Это cleanup тестового стенда, а не критерий готовности продукта.

## 6. Открытые решения

Решения требуют владельца проекта. Документ их не выбирает.

- Диапазон `CLAIM_TTL` и синхронизация со STORE-017.
- Миграции при старте или отдельным шагом.
- Способ обработки reviewed run без `run_git_results`.
- Нужен ли contract-тест observer в текущем этапе.
- Нужен ли прогон dispatch-тестов под runtime-ролью.

## 7. Что не входит

Non-goals из [SPEC.md](SPEC.md) §4 и [OBSERVER_IMPLEMENTATION_PLAN.md](OBSERVER_IMPLEMENTATION_PLAN.md) §1.2:

- Web UI;
- auto-merge;
- auto-deploy;
- broker сообщений;
- exactly-once;
- OS sandbox;
- harness-specific адаптеры.

## 8. Как проверять закрытие

- Каждый пункт P0 имеет ссылку на тест, команду или документ.
- Для observer: прогон `TEST_DATABASE_URL=... make integration`, `make race`, `make build && make smoke`.
- Для deployment: restore drill и smoke на чистом контуре.
- Закрывать пункт без доказательства запрещено.
