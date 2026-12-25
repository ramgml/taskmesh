# TaskMesh Observer — план реализации OBS-SPEC-001

- **Дата:** 2026-12-08; обновлён: 2026-12-15.
- **Статус:** основной этап `OBS-IMP-001…009` реализован и влит в `main`
  (`9facf0d`); открыты follow-up задачи `OBS-FUP-*` и отдельный этап
  клиентской части.
- **Нормативная база:** [OPENCODE_OBSERVER.md](OPENCODE_OBSERVER.md) (OBS-SPEC-001 v0.5), [OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md), [SPEC.md](SPEC.md), [DECISIONS.md](DECISIONS.md).
- **Язык реализации:** Go `1.27+`, reference toolchain `1.27.4`.

Этот документ разбивает реализацию **центрального** `taskmesh-observer` на
атомарные задачи. Он не разрешает начинать реализацию автоматически, не
заменяет OBS-SPEC-001 и не расширяет область интеграции. Решения ревизии v0.5
(OBS-IMP-001) зафиксированы в §3; спецификация принята, но план не расширяет её
область.

## 0. Статус выполнения

Основной этап завершён: все задачи влиты в `main`.

| Задача | Статус | Merge / результат |
|---|---|---|
| OBS-IMP-001 | выполнено | `4c060d4` — OBS-SPEC-001 v0.5 принята |
| OBS-IMP-002 | выполнено | `23c8ed0` |
| OBS-IMP-003 | выполнено | `d83fd30` |
| OBS-IMP-004 | выполнено | `9f02ab6` |
| OBS-IMP-005 | выполнено | `90f9805` |
| OBS-IMP-006 | выполнено | `961174d` |
| OBS-IMP-007 | выполнено | `ff1be5a` |
| OBS-IMP-008 | выполнено | `2dbb79a` |
| OBS-IMP-009 | выполнено | `9facf0d` |

**Примечание:** ACC-OBS-021 в части Caddy/HTTPS/plain HTTP и ACC-OBS-017 в
части боевого VPS остаются «частично»; детали — в
[docs/OBSERVER_ACCEPTANCE.md](OBSERVER_ACCEPTANCE.md). Production rollout и
Caddy-проверки на контуре не выполнялись.

## 1. Границы этапа

### 1.1. Входит в этап

- Центральный сервис `taskmesh-observer` как отдельный Go binary и systemd
  service на узле контура TaskMesh.
- Read-only views TaskMesh и провижининг ролей PostgreSQL для чтения metadata
  и владения схемой `observer`.
- Собственная схема `observer` с outbox-таблицами и snapshot metadata.
- Poll TaskMesh audit stream, snapshot reconciliation, нормализация событий и
  дедупликация по `event_key`.
- Consumer API v1: snapshot, deliveries, ack, dispatch claims, heartbeat,
  release, complete, healthz.
- Идемпотентность mutating endpoints и audit операций.
- Admin CLI `taskmesh-observer admin` для consumers, allowlist и subscriptions.
- Развёртывание: systemd unit, Caddy vhost, env example, metrics/readiness на
  loopback, backup/restore runbook.
- Тесты: unit, real-PostgreSQL integration, concurrency/race, acceptance.

### 1.2. Не входит в этап

Следующие компоненты **не реализуются** этим планом и **MUST NOT**
маскироваться под реализованные, частично готовые или «уже поддержанные»:

- OpenCode V2 plugin (server part, RPC, TUI);
- TUI и любые интерактивные экраны;
- review coordinator;
- reviewer subagent и его permission-профиль;
- Jev и любые другие harness-specific адаптеры;
- auto-dispatch;
- auto-approve;
- auto-merge;
- Web UI;
- внешний notification broker (Kafka, Redis, NATS и т.п.).

Observer без plugin остаётся работоспособным сервисом: события, deliveries,
ack и dispatch claims доступны через HTTP API и проверяются тестами. Полная
приёмка OBS-SPEC-001 без plugin и coordinator не закрывается (см. §8).

## 2. Правила выполнения

- Задача атомарна: одна проверяемая цель, один владелец, ограниченный file
  ownership.
- Каждая кодовая задача выполняется в отдельном Git worktree и на ветке
  `imp-obs-imp-<id>-<short>`.
- Worker тестирует и коммитит, но **не пушит и не мержит**. Мерж выполняет
  оркестратор после зависимостей и integration gate.
- Красные тесты возвращаются тому же worker; другой worker не исправляет код
  мимо него.
- Нельзя начинать задачу на незамерженных зависимостях.
- Миграции схемы observer и миграция TaskMesh views имеют одного владельца
  (OBS-IMP-002 и OBS-IMP-003); параллельное редактирование этих файлов
  запрещено.
- `docs/IMPLEMENTATION_PLAN.md` в рамках observer-работы **не меняется**
  (OBS-014). Зависимость от TaskMesh views фиксируется только в OBS-SPEC-001 и
  этом плане.
- Изменение нормативного поведения допускается только через OBS-IMP-001
  (ревизия v0.5), а не внутри кодовой задачи.
- Перед реализацией конкретных API библиотек проверяется актуальная
  документация (Go, `pgx`, `goose`, OpenAPI tooling), а не память.

## 3. Зафиксированные решения для ревизии спецификации v0.5

Решения ниже внесены в OBS-SPEC-001 ревизией v0.5 задачей OBS-IMP-001.
Canonical-формы ключей и cursor'ов зафиксированы в
[OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md).

| # | Решение | Следствие |
|---|---|---|
| R1 | `run_task_revision` nullable, когда `run_id` null; отсутствующее значение кодируется canonical empty в `event_key`. | События без Run (`failed`/`blocked`/`cancelled`/`done` без Run) не ломают fingerprint; `event_key` и `result_key` используют одну дисциплину canonical empty. |
| R2 | `review_ready` использует canonical reviewed run по OBS-012c. `failed`/`blocked`/`cancelled`/`done` берут `run_id` из последнего status-producing audit record, при отсутствии — null. Git metadata — только по связанному Run. `cancelled` без Run не заимствует прежний `succeeded` Run. | Нет догадок о Run по `current_run_id` или по истории задачи; provenance события объяснима и воспроизводима. |
| R3 | `event_id` — детерминированный UUID из `event_key`. Canonical `event_key`/`result_key` фиксируются implementation note с положительными и отрицательными test vectors. | Повторный poll/restart/reconciliation даёт тот же `event_id`; формат ключей проверяется тестами, а не устной договорённостью. |
| R4 | `GET /tasks`: версионированный materialized snapshot (`snapshot_version`). Первая страница читается в `REPEATABLE READ`, следующие страницы читают ту же версию. Cursor содержит `snapshot_version`, `(updated_at, task_id)` и filter binding. Retention версии и ошибка unknown/expired cursor фиксируются. | Snapshot консистентен между страницами; смена фильтра или истёкшая версия не смешиваются с валидным курсором. |
| R5 | `delivery_cursor` — курсор реальных мутаций delivery: создание, ack, supersede и expired получают новый монотонный cursor; read receipt `pending → delivered` cursor не меняет. `delivery_id` и `event_key` стабильны. `next_delivery_cursor = null` не сбрасывает durable cursor клиента. Superseded не actionable. | Клиент не пропускает изменения статуса и не перечитывает всю историю; keyset-страницы не перескакивают из-за read receipt; повторный GET идемпотентен по delivery. |
| R6 | Subscriptions не ретроактивны: deliveries создаются только для подписок, активных на момент события. Snapshot и claim по `event_id` без delivery остаются доступны. `expired` не воскрешаются, backfill не делается. | Новая подписка не получает старый backlog; восстановление доступа не переписывает историю. |
| R7 | Live-check claim подтверждает состояние на момент одного согласованного чтения и не блокирует TaskMesh. После изменения TaskMesh claim становится stale, event/delivery помечаются `superseded`, окончательная защита — `task_review`. Race-тест допускает `task_not_reviewable` либо выданный claim с последующим supersede. | Observer не сериализуется с TaskMesh mutations; stale допускается только как явно наблюдаемое и обратимое состояние. |
| R8 | DB roles: владелец TaskMesh создаёт views; `taskmesh_observer_migrator` владеет схемой observer и применяет её миграции; `taskmesh_observer` runtime имеет `SELECT` только на views и явные права только на observer-таблицы, без DDL и direct table access. Порядок: roles → TaskMesh views migration → observer migration → service. Роли создаются deploy-шагом, не goose. | Права не зависят от порядка миграций goose; runtime не может создать схему или прочитать таблицы TaskMesh напрямую. |
| R9 | Runtime использует один DB pool на одной БД, чтобы читать views и писать outbox в одной транзакции. | Live-check и создание события/delivery не требуют распределённой транзакции или второго соединения. |
| R10 | Metrics и readiness доступны на loopback admin listener/CLI, не через consumer API. | Consumer token не даёт доступа к операционной телеметрии; публичный healthz остаётся минимальным. |
| R11 | Observer idempotency replay выполняется до state checks; записи не удаляются по TTL. | Повтор после смены состояния возвращает сохранённый ответ, а не новый доменный исход; `observer_idempotency` не чистится обслуживанием. |
| R12 | Nullable `run_task_revision` и все решения R1–R11 требуют новой версии OBS-SPEC (v0.5), а не тихого изменения Draft. | OBS-IMP-001 фиксирует решения, закрывает §16 и переводит документ в Accepted; кодовая задача не меняет спецификацию. |

## 4. Dependency graph и волны

```text
OBS-IMP-001 → OBS-IMP-002 → OBS-IMP-003 ─┬→ OBS-IMP-004 ─┐
                                          └→ OBS-IMP-005 ─┴→ OBS-IMP-006
                                                              → OBS-IMP-007
                                                              → OBS-IMP-008
                                                              → OBS-IMP-009
```

Нормативны только поля **Зависимости** в карточках задач. Схема выше — упрощение.
Базовая последовательность: OBS-IMP-001 → 002 → 003 → 004 → 005 → 006 → 007 →
008 → 009. Параллельно после 003 разрешены только 004 и 005 на разных файлах;
006 зависит от 005 (и от 004 как auth-слоя), 007 — от 006, 008 — от 007,
009 — последняя.

| Волна | Задачи | Параллельность | Статус |
|---|---|---|---|
| W0 | OBS-IMP-001 | Последовательно | выполнено (`4c060d4`) |
| W1 | OBS-IMP-002 | После 001 | выполнено (`23c8ed0`) |
| W2 | OBS-IMP-003 | После 002 | выполнено (`d83fd30`) |
| W3 | OBS-IMP-004, OBS-IMP-005 | Параллельно после 003 на разных файлах: auth/admin и source/normalizer | выполнено (`9f02ab6`, `90f9805`) |
| W4 | OBS-IMP-006 | После 004 и 005 | выполнено (`961174d`) |
| W5 | OBS-IMP-007 | После 006 | выполнено (`ff1be5a`) |
| W6 | OBS-IMP-008 | После 007 | выполнено (`2dbb79a`) |
| W7 | OBS-IMP-009 | Последняя, после 008 | выполнено (`9facf0d`) |

Параллельность W3 допустима только при отсутствии пересечения файлов. Если
004 и 005 начинают менять общий composition root, они интегрируются
последовательно.

## 5. Карточки задач

### OBS-IMP-001 — Ревизия OBS-SPEC-001 v0.5 и принятие

**Зависимости:** нет; опирается на этот план.

**Scope:** `docs/OPENCODE_OBSERVER.md`, `docs/DECISIONS.md`, `README.md`,
точечная ссылка в `docs/SPEC.md`. `docs/IMPLEMENTATION_PLAN.md` не меняется.

**Реализовать:**

- обновить OBS-SPEC-001 до v0.5, статус **Accepted**, дату и историю ревизии;
- внести решения R1–R12 из §3 этого плана в соответствующие разделы
  (события, хранилище, API, права, deployment);
- закрыть §16 «Открытые вопросы для принятия»: каждый вопрос либо становится
  implementation note с test vectors, либо переносится в §15 как осознанно
  отложенное ограничение;
- добавить архитектурное решение **D19** в `docs/DECISIONS.md`: observer —
  отдельный read-only сервис, собственная схема, outbox, at-least-once и
  отсутствие auto-действий;
- добавить ссылку на OBS-SPEC-001 и этот план из `README.md` и из `SPEC.md`
  по FUT-004 (без изменения смысла SPEC);
- явно зафиксировать, что plugin, TUI и coordinator остаются вне scope MVP.

**Критерии:**

- в OBS-SPEC-001 нет MUST с двумя взаимоисключающими трактовками;
- все решения R1–R12 присутствуют и не противоречат друг другу;
- canonical `event_key`/`result_key` и cursor-форматы имеют согласованные
  положительные и отрицательные test vectors в implementation note;
- ссылки из README/SPEC валидны, `docs/IMPLEMENTATION_PLAN.md` не изменён.

**Spec:** OBS-SPEC-001 §16, FUT-004, OBS-014.

### OBS-IMP-002 — TaskMesh read-only contract

**Зависимости:** OBS-IMP-001.

**Scope:** `migrations/00004_observer_views.sql`, deploy-скрипт/runbook
провижининга ролей, `tests/migrations/observer_views_test.go`. Один владелец
на TaskMesh views migration.

**Реализовать:**

- пять views с точным read contract:
  - `observer_project_metadata` — `id`, `name`;
  - `observer_task_metadata` — `id`, `project_id`, `title`, `status`,
    `revision`, `updated_at`, `current_run_id`, `base_commit`, `review_policy`;
  - `observer_run_metadata` — `id`, `task_id`, `run_task_revision`, `attempt`,
    `status`, `started_at`, `finished_at`; alias
    `task_revision AS run_task_revision`;
  - `observer_run_git_metadata` — `run_id`, `base_commit`, `head_commit`,
    `result_ref`, `git_profile_id`;
  - `observer_event_metadata` — `source_cursor`, `task_id`, `run_id`, event type,
    `resulting_status` (text, nullable), timestamp; alias
    `cursor AS source_cursor`. `resulting_status` вычисляется из
    `task_events.data->>'status'`; для `task.failed` без ключа `status` —
    fallback `'failed'`, для остальных типов — `data->>'status'` (nullable);
- views создаются как security-definer (`security_invoker = false`), чтобы
  runtime role читала metadata через привилегии владельца, а не напрямую;
- deploy-шаг/runbook провижининга ролей: `taskmesh_observer_migrator` (владеет
  схемой observer и применяет миграции) и `taskmesh_observer` runtime
  (`SELECT` только на views, явные права только на observer-таблицы);
- порядок провижининга: roles → TaskMesh views migration → observer migration →
  service; роли создаются deploy-шагом, не goose;
- тест на реальном PostgreSQL под runtime role: нет direct `SELECT`, `INSERT`,
  `UPDATE`, `DELETE`, `CREATE`/`ALTER` на таблицы TaskMesh; нельзя прочитать
  `instructions`, `acceptance_criteria`, `context`, `task_snapshot`, `result`,
  `checks`, artifacts.

**Критерии:**

- ACC-OBS-011 проходит без skip;
- runtime role не имеет DDL и direct table access;
- views не раскрывают свободный текст задачи, результат Run и содержимое
  artifacts;
- миграция идемпотентна в чистом окружении и проверена на существующей
  TaskMesh БД.

**Spec:** OBS-012, OBS-012a–e, OBS-013–015, ACC-OBS-011, ACC-OBS-031.

### OBS-IMP-003 — Foundation сервиса и схема observer

**Зависимости:** OBS-IMP-002.

**Scope:** `cmd/taskmesh-observer`, `internal/observer/{config,domain,store/postgres,migrate}`,
`observer/migrations/00001_observer_schema.sql`, `api/observer.openapi.yaml`,
observer testkit на temporary database с реальными ролями.

**Реализовать:**

- entrypoint `cmd/taskmesh-observer` с config, structured logging, graceful
  shutdown, публичным healthz и отдельной readiness-проверкой;
- schema `observer` с отдельной goose version table (например,
  `goose_observer_version`), не пересекающейся с TaskMesh;
- таблицы STORE-001…019: consumers, subscriptions, events, deliveries, dispatch
  claims, audit, idempotency, claim tokens, state;
- snapshot metadata tables для версионированного materialized snapshot
  (версии и materialized rows) в объёме, требуемом R4;
- OpenAPI v1 contract `/v1/observer` с error codes API-006 и status mapping;
- testkit: temporary database, реальные PostgreSQL роли, очистка схемы между
  тестами.

**Критерии:**

- миграции применяются только отдельной командой; runtime стартует без DDL и
  падает при несовпадении версии схемы;
- `UNIQUE(event_key)` — единственная event uniqueness, composite UNIQUE с
  `updated_at` отсутствует;
- partial unique index по `result_key` для `status = 'active'` существует;
- индексы deliveries — `(consumer_id, delivery_cursor)` для keyset-выборки
  `GET /deliveries` и `(consumer_id, status, delivery_cursor)` для выборок по
  статусу и метрик — и snapshots соответствуют запросам API;
- clean migration и upgrade migration проверены на реальном PostgreSQL;
- read-only проверка роли из OBS-IMP-002 продолжает проходить.

**Spec:** OBS-010, OBS-012b/012e/013a, DEP-OBS-004/005/006/007,
STORE-001…023, API-001/002/006/007, ACC-OBS-031.

### OBS-IMP-004 — Consumer auth и admin CLI

**Зависимости:** OBS-IMP-003.

**Scope:** `internal/observer/auth`, admin-часть `cmd/taskmesh-observer`,
tests. Consumer API handlers не входят.

**Реализовать:**

- admin CLI: `bootstrap`, `rotate-token`, `revoke`, `allowlist`,
  `subscription`;
- SHA-256 hash bearer token, constant-time сравнение, raw token выводится ровно
  один раз; `consumer_id` определяется только из token;
- project allowlist обязателен; subscription — подмножество allowlist;
- отключение/удаление доступа (`revoke`, отключение consumer, снятие
  subscription) транзакционно переводит `pending`/`delivered` в `expired` и
  назначает новый `delivery_cursor` по R5;
- consumer token не даёт доступа ни к одной admin-операции; admin — только
  локальный OS-пользователь/Unix socket или отдельный admin secret;
- audit admin-операций без token values.

**Критерии:**

- ACC-OBS-023 проходит;
- применимая часть ACC-OBS-021: revocation немедленно запрещает API-доступ,
  token одного consumer'а не даёт deliveries другого;
- raw token и его пригодный prefix не попадают в логи;
- повторная выдача token инвалидирует старый.

**Spec:** OBS-016–018, DEP-OBS-011–013, OBSSEC-002/003, STORE-001/002.

### OBS-IMP-005 — Source, normalizer, poll и reconciliation

**Зависимости:** OBS-IMP-003.

**Scope:** `internal/observer/{source,events,reconcile,snapshots}`, tests. Может
выполняться параллельно с OBS-IMP-004 на разных файлах.

**Реализовать:**

- durable `observer_state.read_cursor` как singleton; восстановление через
  snapshot reconciliation при потере;
- poll TaskMesh audit stream и snapshot reconciliation: fingerprint
  `(task_id, run_id, status, head_commit, run_task_revision)` через
  `event_key`;
- создание event, deliveries, supersede и cursor mutation в одной транзакции;
- `review_ready` только от canonical reviewed run (OBS-012c); для
  `failed`/`blocked`/`cancelled`/`done` — provenance по R2, без заимствования
  чужого Run;
- детерминированные `event_key` и `event_id` (R3), canonical empty для
  отсутствующих значений;
- `done` по умолчанию без delivery; включение только явной subscription;
- неретроактивные subscriptions (R6); unknown project mapping → `unrouted`,
  без delivery и без auto-action;
- версионированное snapshot materialization (R4) с retention версий;
- batch limits для poll/backfill и отсутствие бесконечной транзакции: цикл
  обрабатывает ограниченную пачку, фиксируется и продолжает.

**Критерии:**

- ACC-OBS-004, ACC-OBS-016, ACC-OBS-018, ACC-OBS-019, ACC-OBS-020,
  ACC-OBS-027, ACC-OBS-028, ACC-OBS-030 и server-side часть ACC-OBS-005;
- audit и snapshot одного fingerprint'а дают один `event_key`/`event_id`;
  изменение `tasks.updated_at` без смены fingerprint'а не создаёт событие;
- `task.completed` при `review_policy = none` не создаёт `review_ready`;
- old `review_ready` после `changes_requested` помечается superseded;
- повторный poll после рестарта не создаёт дубликатов.

**Spec:** EVT-001…013, EVT-001b, EVT-003a, OBS-012c/012d, ROUTE-001…005,
REC-005, REC-008, STORE-002a, STORE-003/004/019/020/021/022, RET-003.

### OBS-IMP-006 — Read API, ack и идемпотентность

**Зависимости:** OBS-IMP-004, OBS-IMP-005.

**Scope:** consumer HTTP handlers в `internal/observer/httpapi`, tests. Контракт
`api/observer.openapi.yaml` создан в OBS-IMP-003; здесь реализуется его
поведение.

**Реализовать:**

- `GET /v1/observer/tasks` с `status`, `project_id`, `limit`,
  `snapshot_cursor`; версионированный snapshot по R4;
- `GET /v1/observer/deliveries` с `after`, `limit`; транзакционный переход
  `pending → delivered` без изменения `delivery_cursor`; новый cursor только при
  реальных мутациях по R5;
- `POST /v1/observer/deliveries/{id}/ack` с `request_key`;
- `GET /v1/observer/healthz` — минимальный unauthenticated ответ;
- строгое отклонение неизвестных query/body полей (`invalid_request`);
- отдельные типы cursor: `snapshot_cursor`, `delivery_cursor`, `event_cursor` —
  взаимная подмена отклоняется;
- body limit 64 KiB по умолчанию и не более 256 KiB; `limit` 1…200, default 50;
- rate limit по consumer;
- ack: ownership, идемпотентность по `request_key`, replay до state checks,
  audit, запрет на cross-project и cross-consumer;
- отсутствие доступа к deliveries и snapshot проектов вне allowlist.

**Критерии:**

- ACC-OBS-001, ACC-OBS-003 (server part), ACC-OBS-004, ACC-OBS-005 (server
  part), ACC-OBS-013, ACC-OBS-014, ACC-OBS-016, ACC-OBS-018, ACC-OBS-019,
  ACC-OBS-022, ACC-OBS-025, ACC-OBS-028, ACC-OBS-029;
- повторный GET deliveries идемпотентен по delivery и не создаёт вторую
  delivery;
- `expired` delivery на ack даёт `invalid_request` с `details.reason`;
- `superseded` delivery не является actionable, но MAY быть acked для очистки
  inbox;
- ack не меняет TaskMesh.

**Spec:** API-002…017, STORE-004/006/007/008/015/020/021/022/023,
OBSSEC-003/005/006/007, RET-004.

### OBS-IMP-007 — Dispatch claims

**Зависимости:** OBS-IMP-006.

**Scope:** dispatch-логика в `internal/observer/dispatch`, tests.

**Реализовать:**

- `POST /v1/observer/dispatches/claim` по `delivery_id` или `event_id`;
- `GET /v1/observer/dispatches?event_id=...` для reconciliation потерянного
  ответа и claim без delivery;
- `heartbeat`, `release`, `complete`;
- canonical `result_key` `(task_id, run_id, run_task_revision,
  coalesce(head_commit,''))`; `observer_claim_tokens`; partial unique active
  claim;
- ленивое истечение lease без инкремента `claim_token`; token увеличивается
  только при создании нового active claim;
- live-check fail-closed: недоступность TaskMesh views → `source_unavailable`;
  несовпадение → `stale_revision`/`task_not_reviewable` и supersede;
  `task.status != review` → `task_not_reviewable`;
- TTL 30 минут по умолчанию, максимум 2 часа; heartbeat не превышает максимум;
- порядок проверок owner → active/expired → `claim_token`; replay идемпотентного
  запроса выполняется до state checks;
- audit claim/heartbeat/release/complete без token values.

**Критерии:**

- ACC-OBS-007, ACC-OBS-008, ACC-OBS-015, ACC-OBS-020, ACC-OBS-024;
- на реальном PostgreSQL воспроизведены гонки двух consumers за один
  `result_key` и гонки claim с TaskMesh mutation (допустимы
  `task_not_reviewable` либо выданный claim с последующим supersede);
- нет ни одной TaskMesh mutation со стороны observer'а;
- после release другой consumer может claim; после complete claim не active;
- истёкший claim не восстанавливается heartbeat'ом.

**Spec:** API-018…029, STORE-004/005/012/013/014/016/017/018/023,
REC-003/004/006/008, OBS-012c.

### OBS-IMP-008 — Deployment, metrics и recovery

**Зависимости:** OBS-IMP-007.

**Scope:** `deploy/taskmesh-observer.service`, отдельный Caddy vhost, env
example, Makefile build targets, `docs/OBSERVER.md`, backup/restore runbook.

**Реализовать:**

- systemd unit `taskmesh-observer.service` с отдельным user,
  `EnvironmentFile` с правами `0600`, `Restart=always`, `ProtectSystem`,
  `NoNewPrivileges`;
- отдельный Caddy vhost/subdomain с HTTPS, backend только loopback/private;
- env example без секретов; build targets для binary и проверок;
- `docs/OBSERVER.md`: установка, провижининг ролей, миграции, admin CLI,
  эксплуатация;
- metrics RET-003 и readiness на loopback admin listener/CLI, не через
  consumer API;
- backup/restore runbook: согласованный снимок с TaskMesh PostgreSQL, повторный
  провижининг ролей (pg_dump не хранит cluster roles), проверка grants,
  cursors и deliveries после restore.

**Критерии:**

- миграции не выполняются при старте сервиса;
- PostgreSQL не публикуется наружу;
- production rollout не выполняется этой задачей;
- ACC-OBS-017 и ACC-OBS-021 проходят на тестовом контуре;
- plain HTTP к observer API отклоняется;
- restore не теряет unacked deliveries и не создаёт дубликатов при повторном
  poll.

**Spec:** DEP-OBS-001…010, RET-003/004/005, OBSSEC-004.

### OBS-IMP-009 — Acceptance и трассировка

**Зависимости:** OBS-IMP-008.

**Scope:** `tests/observer`, `docs/OBSERVER_ACCEPTANCE.md`.

**Реализовать:**

- сквозные acceptance-сценарии observer'а на реальном PostgreSQL;
- трассировку ACC-OBS → тест/evidence;
- явный список non-applicable критериев до появления plugin/coordinator;
- прогон baseline TaskMesh suites для доказательства отсутствия регрессий.

Применимые ACC-OBS: **001, 003 (server part), 004, 005 (server part), 007,
008, 011, 013–025, 027–031**.

Явно non-applicable до plugin/coordinator: **002, 006, 009, 010, 012, 026**, а
также plugin/UI-части ACC-OBS-003/005/006 (серверные части 003/005/006
применимы) и любые проверки TUI, follow binding,
reviewer subagent и `task_review` pipeline.

**Критерии:**

- все применимые ACC-OBS проходят на реальном PostgreSQL без skip;
- baseline TaskMesh suites зелёные;
- `go test ./...`, `go test -race ./...`, integration-прогон и
  `git diff --check` проходят;
- отчёт содержит точные команды, ограничения и явный список non-applicable
  критериев без маскировки.

**Spec:** OBS-SPEC-001 §14, §15.

## 6. Definition of Done

Чек-лист применяется к новым задачам `OBS-FUP-*`; для `OBS-IMP-001…009`
выполнение подтверждено статусами и merge в §0.

Для каждой задачи:

- [ ] Все зависимости влиты в базовую ветку worktree.
- [ ] Реализован только scope задачи; чужие файлы не изменены.
- [ ] Добавлены или обновлены тесты из критериев задачи.
- [ ] `gofmt` применён к изменённым Go files.
- [ ] `go vet ./...` проходит.
- [ ] `go test ./...` проходит.
- [ ] `go test -race ./...` проходит, если затронут runtime code.
- [ ] Real-PostgreSQL integration проходит без skip в release-прогоне.
- [ ] `git diff --check` проходит.
- [ ] Нет secrets, token values, harness-specific кода и незапрошенных
  generated artifacts.
- [ ] Коммит содержит ID задачи в subject.
- [ ] В результате указаны commit SHA, запущенные команды и известные
  ограничения.

## 7. Риски и ограничения

- **Роли не входят в pg_dump.** Restore БД не восстанавливает cluster roles;
  runbook обязан повторно провижинить `taskmesh_observer_migrator` и
  `taskmesh_observer`, иначе сервис не стартует или теряет grants.
- **Docker PostgreSQL не публикует порт.** Observer подключается только через
  loopback/private socket или приватную сеть; публикация БД наружу запрещена
  (DEP-OBS-009).
- **Длительный `REPEATABLE READ` poll.** Большие пачки и медленные snapshot
  версии удерживают снимок и мешают vacuum; нужны batch limits, индексы и
  метрики lag. Бесконечная транзакция запрещена.
- **Storage growth.** `observer_events` и `observer_idempotency` не удаляются
  по TTL; рост контролируется архивацией acked deliveries и эксплуатационными
  метриками, а не удалением гарантий.
- **Observer опционален.** Он не импортируется в `taskmesh-server` и
  `taskmesh-mcp`, не является их зависимостью и не меняет обязательные профили
  TaskMesh. Его отключение не влияет на claim/complete/review.
- **Полная приёмка OBS-SPEC-001 не закрывается** без OpenCode V2 plugin и
  review coordinator: критерии 002, 006, 009, 010, 012, 026 и plugin/UI-части
  остаются открытыми по определению.
- **Фактический остаток на 2026-12-15:**
  - Caddy/HTTPS/plain HTTP не проверены на контуре (ACC-OBS-021 — частично);
  - systemd и production rollout не выполнялись;
  - restore боевого VPS не проверялся (ACC-OBS-017 — частично);
  - полная приёмка OBS-SPEC-001 по-прежнему не закрывается без OpenCode
    plugin, TUI и review coordinator.

## 8. Следующий этап

Клиентский этап не начат и требует отдельного плана. Текущий этап центрального
observer'а завершён. Сейчас клиентская часть только перечисляется, без задач
реализации:

- OpenCode V2 plugin: server part, RPC plugin↔TUI, TUI inbox, durable
  `snapshot_cursor`/`delivery_cursor`/inbox, polling, ack/claim/heartbeat/
  release/complete;
- review coordinator: reviewer TaskMesh identity, read-only Git identity,
  `task_get`/handoff/fetch, review worktree, `prepareReview`/`submitReview`,
  `task_review`;
- reviewer subagent и его permission-профиль;
- project mapping и follow binding;
- bundle fallback, если он будет принят.

Ни один из этих компонентов не входит в текущий этап и не должен появляться в
коде observer'а.

## 9. Follow-up задачи (OBS-FUP)

### OBS-FUP-001 — Dispatch retry и перечитывание состояния

**Зависимости:** нет.

**Scope:** `internal/observer/store/postgres/dispatch.go`, профильные
observer-тесты.

**Реализовать:**

- детерминированный store-level тест на три `40001` (fault injection);
- ленивое истечение в `hasActiveClaim` (`lease_expires_at > now()`);
- ограниченное ожидание/повтор после исчерпания retry вместо немедленного
  `internal_error`.

**Критерии:**

- тест на три `40001` проходит детерминированно;
- истёкший lease не считается активным в `hasActiveClaim`;
- после исчерпания retry возврат ограниченного ожидания/повтора, а не
  немедленный `internal_error`.

**Spec:** STORE-004/005/012/013/014/016/017/018, API-018…029.

### OBS-FUP-002 — Синхронизация OBS-SPEC-001 и OpenAPI

**Зависимости:** нет.

**Scope:** `docs/OPENCODE_OBSERVER.md`, `api/observer.openapi.yaml`, при
необходимости `docs/OBSERVER_ACCEPTANCE.md`.

**Реализовать:**

- описать `task_not_reviewable` с
  `details.reason = reviewed_run_has_no_git_result` в API-019/ACC-OBS-008;
- зафиксировать допустимые значения `details.reason` в
  `api/observer.openapi.yaml`;
- согласовать STORE-017 и фактический диапазон
  `TASKMESH_OBSERVER_CLAIM_TTL` (`> 0`, max `2h`);
- привести `details.reason` в пути supersede к единообразию.

**Критерии:**

- OBS-SPEC-001, OpenAPI и acceptance не расходятся по кодам и причинам;
- допустимые значения `details.reason` перечислены в OpenAPI;
- диапазон TTL в STORE-017 совпадает с фактическим.

**Spec:** API-019, ACC-OBS-008, STORE-017.

### OBS-FUP-003 — HTTP-маппинг ошибок и low-замечания API

**Зависимости:** OBS-FUP-001 (пересечение по dispatch-файлам).

**Scope:** `internal/observer/httpapi/**`, `internal/observer/dispatch/**`,
`internal/observer/store/postgres/dispatch.go`, observer-тесты.

**Реализовать:**

- маппинг отмены контекста без `internal_error`;
- проверка token для terminal claim;
- allowlist в `GET /dispatches`;
- нормализация пробелов fingerprint;
- audit неуспешных операций;
- логирование внутренних причин ошибок;
- строгость валидации относительно OpenAPI.

**Критерии:**

- отмена контекста не маскируется под `internal_error`;
- terminal claim проверяет token;
- `GET /dispatches` соблюдает allowlist;
- fingerprint нормализован по пробелам;
- неуспешные операции попадают в audit;
- внутренние причины ошибок логируются, валидация соответствует OpenAPI.

**Spec:** API-002…029, OBSSEC-003/005/006/007.

### OBS-FUP-004 — Индекс deliveries под метрики

**Зависимости:** нет.

**Scope:** `observer/migrations/**`, observer-тесты, `docs/OBSERVER.md` при
необходимости.

**Реализовать:**

- новая observer-миграция с индексом `(status, created_at)` для
  `observer_deliveries`;
- проверка планов запросов и метрик на реальном PostgreSQL.

**Критерии:**

- миграция применяется на чистом и существующем окружении;
- планы запросов метрик используют новый индекс на реальном PostgreSQL.

**Spec:** RET-003, STORE-004.

### OBS-FUP-005 — Автоматизация restore и CI

**Зависимости:** OBS-IMP-008, OBS-IMP-009.

**Scope:** `tests/observer/**`, `docs/OBSERVER.md`/`docs/DEPLOYMENT.md` при
необходимости.

**Реализовать:**

- применить ownership-SQL из runbook в restore-тесте для
  `pg_restore --no-owner` и проверить владельцев всех объектов схемы `observer`;
- явное требование в CI/инструкции: совместимый `pg_dump` (major ≥ сервера)
  или `TASKMESH_POSTGRES_CONTAINER`;
- проверка `provision_roles.sql` на чистом кластере.

**Критерии:**

- restore-тест проверяет владельцев всех объектов схемы `observer` после
  `pg_restore --no-owner`;
- CI/инструкция фиксирует требование к версии `pg_dump` или
  `TASKMESH_POSTGRES_CONTAINER`;
- `provision_roles.sql` проверен на чистом кластере.

**Spec:** DEP-OBS-001…010, RET-004/005.

### OBS-FUP-006 — Контурная приёмка deployment

**Зависимости:** OBS-FUP-005.

**Scope:** конфигурация/документы приёмки, без изменения нормативного
контракта.

**Реализовать:**

- реальные `caddy validate`, ACME HTTP-01/TLS-ALPN-01, plain HTTP `403`,
  HTTPS `healthz`;
- установка и запуск systemd unit под `taskmesh-observer`;
- restore на тестовом/боевом контуре;
- обновить evidence и статусы в `docs/OBSERVER_ACCEPTANCE.md`.

Production rollout — отдельное решение человека, не входит в задачу.

**Критерии:**

- ACC-OBS-021 и ACC-OBS-017 подтверждены на контуре с evidence;
- статусы в `docs/OBSERVER_ACCEPTANCE.md` обновлены без завышения.

**Spec:** ACC-OBS-017, ACC-OBS-021, DEP-OBS-001…013.

### OBS-FUP-007 — Не-observer разделы `docs/DEPLOYMENT.md`

**Зависимости:** нет.

**Scope:** `docs/DEPLOYMENT.md`.

**Реализовать:**

- убрать передачу DSN в argv (`--dsn "$DSN"` и аналоги) в TaskMesh-разделах
  admin/runner, привести к практике файлов секретов.

Нормативное поведение не меняется.

**Критерии:**

- в TaskMesh-разделах `docs/DEPLOYMENT.md` DSN не передаётся через argv;
- примеры приведены к практике файлов секретов.

Порядок и параллельность: FUP-002 и FUP-007 — документация, могут идти
параллельно; FUP-001 и FUP-003 пересекаются по dispatch-файлам и идут
последовательно; FUP-004 — отдельный владелец миграций; FUP-005 и FUP-006 — после
кодовых/доковых задач.
