# TaskMesh observer и интеграция с OpenCode V2

- **ID:** OBS-SPEC-001
- **Статус:** Accepted integration spec v0.5
- **Дата:** 2026-12-08 (ревизия 5)
- **Нормативная база:** [SPEC.md](SPEC.md), [DECISIONS.md](DECISIONS.md), [AGENT_PROTOCOL.md](AGENT_PROTOCOL.md)
- **Область:** опциональная интеграция; не является частью baseline TaskMesh.

История ревизии:

- **v0.4 — Draft.** Зафиксированы observer, outbox, snapshot/delivery cursor'ы и
  dispatch claim.
- **v0.5 — Accepted (OBS-IMP-001).** Приняты решения R1–R12: nullable
  `run_task_revision` без Run; provenance Run по правилу R2; детерминированный
  `event_id`; версионированный per-consumer snapshot; cursor мутаций delivery;
  неретроактивные subscriptions; live-check без блокировки TaskMesh; отдельные
  DB-роли; admin-only metrics/readiness; replay до state checks; один pool для
  views и outbox (R9); новая ревизия вместо тихого изменения Draft (R12). §16
  закрыт.
  Canonical-формы и test vectors вынесены в
  [OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md). OpenCode
  plugin, TUI и review coordinator остаются вне scope central observer.

Слова **MUST**, **MUST NOT**, **SHOULD** и **MAY** используются в значении
[SPEC.md §1](SPEC.md#1-нормативный-язык). Требования имеют стабильные
идентификаторы; изменение смысла требования требует новой версии этого
документа.

Этот документ описывает **опциональную** интеграцию. Она:

- **MUST NOT** изменять обязательные профили `R-MCP`, `S-MCP` и `REST/OpenAPI`
  из [SPEC.md §7](SPEC.md#7-требования-подключения-без-разработки);
- **MUST NOT** требоваться для работы TaskMesh, для claim/complete/review задач
  или для подключения нового harness;
- **MUST NOT** добавлять Web UI, GUI-плагин или обязательный локальный
  компонент TaskMesh;
- **MAY** быть не установлена, отключена или удалена без изменения поведения
  TaskMesh.

Observer и OpenCode plugin являются **новыми** компонентами этой интеграции.
Их API, таблицы, именованные поля (включая `event_cursor`, `delivery_cursor`,
`snapshot_cursor`, `source_cursor`, `superseded_at`, `claim_token`), новые
error codes, имена RPC-методов и конфигурационные ключи, описанные ниже,
являются требованиями OBS-SPEC-001, а не существующим контрактом TaskMesh.
Конкретные сигнатуры OpenCode V2 plugin SDK и доступные хуки **MUST**
проверяться по актуальной документации OpenCode при реализации; документ
фиксирует требуемое поведение, а не конкретную версию SDK.

## 1. Назначение и границы

### 1.1. Назначение

**OBS-001.** Должен существовать один центральный observer, обслуживающий все
проекты TaskMesh на одном контуре.

**OBS-002.** Observer MUST предоставлять notification/inbox для одного или
нескольких OpenCode consumer'ов: доставлять метаданные о переходах задач в
состояния, требующие внимания человека или review.

**OBS-003.** Observer MUST быть отдельным сервисом. Он MUST NOT заменять
MCP/REST, MUST NOT быть harness adapter'ом и MUST NOT выполнять роль
универсального клиента TaskMesh.

**OBS-004.** Observer MUST NOT:

- claim'ить задачи TaskMesh;
- выполнять `task_review`, `task_resolve`, `task_requeue`, `task_cancel` или
  любую другую мутацию TaskMesh;
- менять `tasks`, `task_runs`, `task_events`, `task_reviews`,
  `run_git_results` или `agents`;
- выдавать себя за reviewer, worker или administrator TaskMesh.

**OBS-005.** Observer видит только метаданные задач. Task instructions,
acceptance criteria, prompt'ы, transcript'ы, логи, содержимое artifacts,
Git diff и credentials **MUST NOT** попадать в observer events, deliveries или
логи observer'а.

**OBS-006.** Интеграция с OpenCode V2 является опциональной. Она MAY
отсутствовать на конкретной машине, а её отключение MUST NOT влиять на
claim/complete/review через MCP или REST.

### 1.2. Вне scope MVP

**OBS-007.** В MVP этой интеграции **MUST NOT** входить:

- Jev и любые другие harness-specific адаптеры, кроме явно описанного
  OpenCode V2 plugin;
- auto-dispatch задач;
- auto-approve и auto-merge;
- GUI, Web UI и dashboard;
- отдельный notification broker (Kafka, Redis, NATS, очередь сообщений);
- per-project watcher-токены и отдельный observer на проект;
- принудительная остановка harness или управление процессами OpenCode.

### 1.3. Соответствие инвариантам TaskMesh

**OBS-008.** Интеграция MUST сохранять инварианты [SPEC.md](SPEC.md):

| Инвариант TaskMesh | Как соблюдается |
|---|---|
| PostgreSQL — источник истины ownership | Observer только читает TaskMesh; dispatch claim observer'а не является claim'ом TaskMesh |
| Не более одного active Run на Task | Observer не создаёт Runs |
| At-least-once | Доставка observer'а тоже at-least-once; дедупликация по `event_key` |
| Review/rework только через `task_review` | Observer и plugin не подменяют review action |
| Git handoff использует reviewer credentials | Reviewer credential не передаётся worker'у; coordinator владеет им, а reviewer subagent не получает его явно в prompt/args |
| Результат universal client — `self_reported` | Уведомление observer'а не повышает verification level |
| Нет auto-merge | Approve в TaskMesh не означает merge; observer не выполняет merge |
| Secrets не попадают в events/artifacts/Git | Payload observer'а содержит только метаданные |

## 2. Термины

| Термин | Определение |
|---|---|
| **Observer** | Центральный сервис `taskmesh-observer`, который читает метаданные TaskMesh, формирует нормализованные события и доставляет их consumer'ам |
| **Consumer** | Стабильная identity экземпляра OpenCode и/или пользователя, зарегистрированная в observer'е; имеет token hash и project allowlist |
| **Subscription** | Явная привязка `consumer_id` к `project_id`, разрешающая доставку событий этого проекта |
| **Delivery** | Экземпляр доставки одного события одному consumer'у; имеет статус `pending`, `delivered`, `acked` или `expired` |
| **Event** | Нормализованное неизменяемое metadata-событие TaskMesh, созданное observer'ом и идентифицируемое `event_id` и `event_key` |
| **Dispatch claim** | Локальная эксклюзивная аренда observer'а, подтверждающая, что один consumer/координатор начал review конкретного результата; не является TaskMesh claim |
| **Review coordinator** | Trusted локальный компонент, который владеет reviewer TaskMesh/Git credentials, выполняет `task_get`, fetch, готовит review worktree/`reviewContext` и `task_review`; claim/heartbeat/release/complete делает plugin; reviewer subagent не запускает |
| **Reviewer subagent** | Настроенный OpenCode subagent `reviewer` (или эквивалентный) с ограниченным permission-профилем; запускается plugin'ом в подготовленном review worktree и возвращает findings/рекомендацию |
| **Project mapping** | Соответствие `project_id` TaskMesh и локального проекта OpenCode, включая разрешённый каталог исполнения review |
| **Follow binding** | Временная привязка OpenCode session к проекту для показа inbox и выполнения действий; имеет TTL и снимается при закрытии session |

**TERM-001.** Consumer — это стабильная identity OpenCode instance/пользователя.
Consumer **MUST NOT** определяться:

- идентификатором отдельной session;
- текущим рабочим каталогом (CWD);
- отдельным Git checkout;
- именем harness или именем модели.

**TERM-002.** Subscription **MUST** быть явной привязкой consumer'а к
`project_id`. Наличие проекта в TaskMesh, открытый каталог или факт запуска
OpenCode в репозитории **MUST NOT** создавать subscription автоматически.

**TERM-003.** CWD, location, имя каталога и текущая session **MUST NOT** быть
ключом маршрутизации событий. Маршрутизация определяется только `project_id`
события и subscriptions consumer'а.

**TERM-004.** `project_id` — стабильный идентификатор проекта TaskMesh.
`project_name` — отображаемое имя для UI. Ни то, ни другое не является
файловым путём.

## 3. Архитектура

### 3.1. Поток данных

```text
TaskMesh PostgreSQL
  tasks, task_runs, run_git_results, task_events, projects
        │
        │ SELECT (read-only role)
        ▼
taskmesh-observer (systemd, узел контура TaskMesh)
  ├─ poll TaskMesh tables/views
  ├─ observer_* outbox tables
  └─ HTTPS API v1 + bearer
        │
        │ HTTPS (metadata only)
        ▼
OpenCode V2 server plugin
  ├─ observer token: claim/heartbeat/release/complete
  ├─ durable snapshot_cursor/delivery_cursor/inbox (ctx.storage)
  ├─ RPC plugin↔TUI: snapshot/sync/ack/snooze/claimReview/heartbeat/release/complete
  ├─ local RPC plugin↔coordinator: prepareReview/submitReview
  └─ TUI: inbox, counters, /taskmesh, findings + human confirmation gate

  prepareReview(reviewed_run_id, run metadata, event context)
        │
        ▼
review coordinator (trusted local component)
  ├─ TaskMesh reviewer identity (tasks:read, review)
  ├─ Git read-only identity
  ├─ task_get/run_git_handoff_get, live-проверка, fetch
  ├─ готовит reviewContext: task, diff/файлы, acceptance criteria, checks,
  │  previous findings + worktree path
  └─ task_review (MCP/REST, reviewer identity, только после submitReview/confirmation)
        │
        │ reviewContext + worktree path → plugin (subagent не запускает)
        ▼
OpenCode V2 server plugin: spawn reviewer subagent в этом worktree
        │
        ▼
OpenCode reviewer subagent (`reviewer`, отдельный review worktree)
  ├─ read/glob/grep + read-only Git; edit/shell/execute/MCP/commit/push denied
  └─ findings/рекомендация → plugin/TUI; TaskMesh/Git/observer credentials не передаются

plugin/TUI: findings → human confirmation → submitReview(...) → coordinator.task_review
```

**OBS-009.** Observer **MUST** разворачиваться на узле контура TaskMesh рядом с
API как отдельный systemd service `taskmesh-observer.service`. Конкретный узел
определяется deployment; `hermes-orenda` — пример, а не нормативное требование.
Observer **MUST NOT** быть частью процесса `taskmesh-server`.

**OBS-010.** Observer **MUST** иметь собственную схему `observer` (или
эквивалентный выделенный namespace) для outbox-таблиц. Схема TaskMesh **MUST
NOT** использоваться для записи observer'ом. Схемой `observer` владеет и
миграции применяет отдельная роль `taskmesh_observer_migrator` (OBS-013a);
runtime-роль `taskmesh_observer` не имеет DDL.

**OBS-011.** Plugin **MUST** быть отдельным пакетом OpenCode V2 (server + RPC +
TUI) и **MUST NOT** входить в core TaskMesh, `taskmesh-mcp` или
`taskmesh-server`.

### 3.2. Права PostgreSQL

**OBS-012.** Чтение TaskMesh observer'ом MUST идти только через стабильные
read-only views. Роль `taskmesh_observer` MUST иметь `SELECT` только на эти
views; direct table `SELECT` для observer role запрещён. Views MUST отдавать
только metadata:

- `observer_project_metadata`: `id`, `name`;
- `observer_task_metadata`: `id`, `project_id`, `title`, `status`, `revision`,
  `updated_at`, `current_run_id` (nullable metadata), `base_commit`,
  `review_policy`;
- `observer_run_metadata`: `id`, `task_id`, `run_task_revision`, `attempt`,
  `status`, `started_at`, `finished_at`; view MUST alias
  `task_revision AS run_task_revision`;
- `observer_run_git_metadata`: `run_id`, `base_commit`, `head_commit`,
  `result_ref`, `git_profile_id`;
- `observer_event_metadata`: `source_cursor`, `task_id`, `run_id`, event type,
  `resulting_status` (text, nullable), timestamp. `resulting_status` вычисляется
  view из `task_events.data->>'status'`; для `task.failed` без ключа `status` —
  fallback `'failed'` (attempts_exhausted event из claim), для остальных типов —
  `data->>'status'` (nullable, если ключа нет). Payload events observer'ом не
  читается: доступно только это вычисленное поле. Если в TaskMesh колонка
  называется `cursor`, view MUST отдавать alias `cursor AS source_cursor`;
  observer read contract использует только `source_cursor`.

**OBS-012a.** Роль observer'а MUST NOT иметь `SELECT` на
`tasks.instructions`, `tasks.acceptance_criteria`, `tasks.context`,
`task_runs.task_snapshot`, `task_runs.result`, `run_git_results.checks`,
свободный текст Git-результатов и artifacts. Эти поля не нужны для
notification/inbox и не должны быть доступны observer'у.

**OBS-012b.** Должны существовать две отдельные DB-роли:

- `taskmesh_observer_migrator` — владеет схемой `observer` и применяет её
  миграции; DDL есть только у неё;
- `taskmesh_observer` — runtime: `USAGE` на схему TaskMesh и схему `observer`,
  `SELECT` только на пять views OBS-012, явные `INSERT`/`UPDATE`/`DELETE`
  только на observer-таблицы, без DDL и без direct table access к таблицам
  TaskMesh.

Роли создаёт deploy-шаг, а не goose-миграция. Column grants внутри views — деталь
реализации views, а не разрешение на direct table `SELECT`.

**OBS-012c.** Для review observer MUST вычислять канонический **reviewed run**
из `observer_run_metadata`:

1. `task_id` = задача события;
2. `status = 'succeeded'`;
3. ordering: `attempt DESC`, затем `finished_at DESC NULLS LAST`, затем
   `started_at DESC NULLS LAST`, затем `id DESC`;
4. первый row — reviewed run.

Сравнение `run_task_revision` с `tasks.revision` **MUST NOT** выполняться:
`tasks.revision` инкрементируется на claim/complete/review, а
`run_task_revision` — снимок revision на момент run. Freshness review
проверяется через `task.status = review`, canonical reviewed run,
`run_git_results` и `event.run_id`, а не через равенство revision.

`run_git_results` MUST браться по `reviewed_run.id`; `base_commit`/`head_commit`/
`result_ref` события — из `observer_run_git_metadata`, а не из `tasks.base_commit`.
`tasks.current_run_id` в review MAY быть NULL и **MUST NOT** использоваться как
признак reviewed run.

**OBS-012d.** Зафиксированы два разных значения:

- `run_task_revision` — `task_runs.task_revision` снимок reviewed run'а;
  используется для identity результата, claim expected, `result_key` и
  `event_key`;
- `current_task_revision` — текущий `tasks.revision` из `task_get` на момент
  review submit; именно он передаётся в `task_review.task_revision`. В claim
  response одноимённое поле — только advisory `tasks.revision`, наблюдавшееся
  observer'ом на live-check; coordinator **MUST NOT** использовать его как
  expected revision и берёт свежий `task_get.revision`.

Эти значения MAY различаться и **MUST NOT** подменять друг друга.

**OBS-012e.** Runtime использует один DB pool на одной БД, чтобы читать views и
писать observer outbox в одной транзакции. Отдельный DSN, второе соединение или
распределённая транзакция для этой операции **MUST NOT** требоваться.

**OBS-013.** Права роли MUST реализовывать OBS-004: роль observer'а MUST NOT
иметь `INSERT`, `UPDATE`, `DELETE` или `TRUNCATE` на таблицы TaskMesh и MUST
NOT менять ownership, locks, events, reviews или idempotency records TaskMesh.
Это ограничение действует и для `taskmesh_observer_migrator`: она владеет только
схемой `observer`.

**OBS-013a.** Порядок провижининга и запуска MUST быть таким:

1. deploy-шаг создаёт роли `taskmesh_observer_migrator` и `taskmesh_observer`;
2. применяется TaskMesh migration, создающая views OBS-012;
3. `taskmesh_observer_migrator` применяет миграции схемы `observer`;
4. запускается `taskmesh-observer.service`.

Роли **MUST NOT** создаваться внутри goose-миграции. Runtime **MUST NOT**
создавать схему или применять миграции при старте. Гранты на observer-таблицы
выдаёт observer-миграция от имени `taskmesh_observer_migrator` после создания
таблиц; runtime получает явные `INSERT`/`UPDATE`/`DELETE` на них. Для
установленного observer deploy-шаг после провижининга ролей **MUST**
идемпотентно выдать или повторить grants на views.

**OBS-014.** Views из OBS-012 MUST создаваться отдельной миграцией TaskMesh
как часть этой интеграции; это отдельная задача TaskMesh, а не изменение
observer'а. Эта миграция выполняется после провижининга ролей и до миграции
схемы observer (OBS-013a). Goose-миграция views **MUST** быть безопасной при
отсутствии observer-ролей: условные `GRANT` через `pg_roles`/`DO` block, без
падения. Она **MUST NOT** требовать observer для обычного TaskMesh deploy.
`docs/IMPLEMENTATION_PLAN.md` в этой ветке не
меняется; зависимость
от TaskMesh migration views фиксируется только в этой спецификации. Имена views
и точный набор колонок — стабильный read contract observer'а. Observer MUST NOT
читать таблицы TaskMesh напрямую в обход views.

**OBS-015.** Отсутствие права записи в TaskMesh MUST проверяться тестом прав
(см. ACC-OBS-011), а не только конфигурацией.

### 3.3. Observer API и аутентификация

**OBS-016.** Observer API MUST работать только по HTTPS. Bearer token в
заголовке `Authorization` обязателен для всех endpoints, кроме
`GET /v1/observer/healthz`; healthz — единственное unauthenticated исключение
с минимальным ответом.

**OBS-017.** Bearer token observer'а MUST мапиться на `consumer_id` и
project allowlist. `consumer_id` **MUST** браться только из токена и **MUST
NOT** приниматься из query, body или заголовка, задаваемого клиентом.

**OBS-018.** Токен observer'а даёт доступ только к metadata API observer'а и
MUST NOT приниматься API TaskMesh, MCP, Git remote или review action.

### 3.4. Границы реализации

| Компонент | Язык / форма | Владеет | MUST NOT |
|---|---|---|---|
| `taskmesh-observer` | отдельный Go binary, systemd | чтением TaskMesh, `observer_*`, HTTP API v1 | писать в TaskMesh, выполнять review/claim/cancel |
| OpenCode plugin | отдельный TypeScript-пакет OpenCode V2 | observer token, claim/heartbeat/release/complete, polling, cursors, RPC, TUI inbox, spawn reviewer subagent в подготовленном worktree, показ findings и human confirmation gate | содержать TaskMesh core, хранить reviewer/Git credentials, выполнять `task_review` |
| Review coordinator | trusted локальный компонент | reviewer TaskMesh token, Git read-only identity, `task_get`/handoff/fetch, подготовка review worktree/`reviewContext`, `task_review` | вызывать observer API, хранить observer token, запускать reviewer subagent или OpenCode |
| OpenCode reviewer subagent | настроенный OpenCode subagent `reviewer`, запускается plugin'ом в review worktree, подготовленном coordinator'ом | анализ переданных задачи, diff/файлов, acceptance criteria и checks; возврат findings/рекомендации plugin'у | edit, произвольный shell, execute, MCP/TaskMesh, commit/push, `envsitter_*`, `task_review`, запуск собственных subagent'ов |

## 4. Нормализованное событие

### 4.1. Обязательные поля

**EVT-001.** Нормализованное событие MUST содержать как минимум:

| Поле | Тип | Обязательность | Смысл |
|---|---|---|---|
| `event_id` | UUID | да | Стабильный ID события observer'а |
| `event_cursor` | opaque string | да | Монотонный непрозрачный `event_cursor` observer'а |
| `event_key` | string | да | Ключ дедупликации (см. EVT-003) |
| `event_type` | enum | да | `review_ready`, `failed`, `blocked`, `cancelled`; `done` — опционально |
| `project_id` | UUID | да | Проект TaskMesh |
| `project_name` | string | да | Отображаемое имя проекта |
| `task_id` | UUID | да | Задача |
| `task_title` | string | да | Заголовок задачи (метаданные) |
| `status` | enum | да | Фактический статус TaskMesh на момент формирования: `review`, `failed`, `blocked`, `cancelled`, `done` |
| `run_task_revision` | integer или null | да | Снимок revision из `task_runs.task_revision` связанного Run'а; null, если `run_id` null |
| `run_id` | UUID или null | да | Run, к которому относится событие, если применимо |
| `attempt` | integer или null | да | Номер попытки Run, если применимо; metadata, не входит в `event_key` |
| `source_cursor` | opaque string | да | Стабильная позиция источника (TaskMesh audit cursor) или детерминированный snapshot-ключ |
| `base_commit` | string или null | да | Полный Git SHA базового commit, если задача Git-capable |
| `head_commit` | string или null | да | Полный Git SHA результата, если известен |
| `result_ref` | string или null | да | Server-issued result ref, если известна |
| `created_at` | RFC 3339 | да | Время создания события observer'ом |
| `task_updated_at` | RFC 3339 или null | нет | `tasks.updated_at` для отображения; metadata, **не входит** в `event_key` |

**EVT-001a.** Для `review_ready` `run_id` MUST быть canonical reviewed run
(OBS-012c), `run_task_revision` MUST браться из `task_runs.task_revision` этого
run, а `base_commit`/`head_commit`/`result_ref` — из `run_git_results` того же
run. `tasks.base_commit` **MUST NOT** использоваться для события: это может
быть база следующего run. `run_task_revision` — identity результата Run и MAY
отличаться от `tasks.revision`/`current_task_revision` на момент review.

**EVT-001b.** Provenance Run для остальных типов события нормативен.
Status-producing audit event types: `task.completed`, `task.failed`,
`task.blocked`, `task.cancelled`, `task.reviewed`.

- `failed`, `blocked`, `cancelled`, `done` — `run_id` MUST браться из последнего
  (`source_cursor DESC`) status-producing audit record в
  `observer_event_metadata` с `task_id` события, у которого
  `observer_event_metadata.resulting_status` совпадает с `event.status`.
  Колонка вычисляется view по OBS-012: `task_events.data->>'status'`, а для
  `task.failed` без ключа `status` — fallback `'failed'`
  (attempts_exhausted). Если запись найдена, но её `run_id` null
  (например, `task.cancelled`), то `run_id`, `run_task_revision` и Git metadata
  равны null. Если записи нет — тоже null;
- Git metadata (`base_commit`, `head_commit`, `result_ref`) MUST читаться только
  по связанному Run; при `run_id = null` эти поля равны null;
- `cancelled` без Run **MUST NOT** заимствовать прежний `succeeded` Run;
- `tasks.current_run_id` **MUST NOT** использоваться как источник `run_id`
  события;
- `review_ready` — единственное исключение: `run_id` берётся из canonical
  reviewed run (EVT-001a, OBS-012c), а не из audit-run.

Snapshot reconciliation **MUST** использовать тот же
`observer_event_metadata.resulting_status` и то же правило, а не альтернативную
эвристику по runs.

**EVT-002.** `event_type` и `status` связаны, но не взаимозаменяемы:

- `review_ready` **MUST** соответствовать фактическому `task.status = review`;
- `failed` — `task.status = failed`;
- `blocked` — `task.status = blocked`;
- `cancelled` — `task.status = cancelled`;
- `done` — `task.status = done` и только при явно включённой опции
  (по умолчанию выключено).

**EVT-003.** `event_key` MUST быть стабильным fingerprint'ом состояния,
построенным как:

```text
task_id + run_id + status + head_commit + run_task_revision
```

Отсутствующие значения кодируются канонически (canonical empty); `head_commit` —
полным SHA без сокращений; `run_task_revision` — целочисленный снимок
`task_runs.task_revision` Run'а, к которому относится событие (OBS-012d), либо
canonical empty, если `run_id = null` (R1). Точный canonical-формат v1, порядок
полей, кодирование empty и test vectors зафиксированы в
[OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md); формат
MUST NOT зависеть от PostgreSQL. `event_key` и `result_key` MUST использовать
одну дисциплину canonical empty.
`tasks.updated_at` **MUST NOT**
входить в `event_key`: это технический timestamp, который меняется на любом
UPDATE задачи и не является transition discriminator. `created_at`/`updated_at`
observer-строки, `attempt` и `source_cursor` также **MUST NOT** входить в
`event_key`; `source_cursor` — только provenance metadata. Один и тот же state
fingerprint, обнаруженный через audit event или через snapshot, MUST давать один
и тот же `event_key`. Уникальность в `observer_events` MUST обеспечиваться
**только** по `event_key`; отдельный UNIQUE-кортеж по полям события (включая
`updated_at`) **MUST NOT** создаваться. `event_key` — каноническое строковое
представление fingerprint'а. Формат v1 заморожен после первого deploy.
Изменение формата — breaking migration с пересчётом и дедупликацией
существующих ключей; в v1 оно **MUST NOT** выполняться.

**EVT-003a.** `event_id` MUST быть детерминированным UUID, вычисленным как
UUIDv5 от canonical `event_key` с фиксированным namespace observer'а. Namespace
и canonical-строка заданы в
[OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md). Один
`event_key` MUST давать один `event_id` при повторном poll, рестарте и
snapshot reconciliation; формат MUST NOT зависеть от PostgreSQL.

**EVT-004.** Один и тот же state fingerprint (EVT-003) **MUST** всегда давать
один `event_key`, одно событие `observer_events` и одну delivery на consumer.
Повторный poll, рестарт observer'а, повторная доставка, audit/snapshot
reconciliation и изменение `tasks.updated_at` без изменения fingerprint
**MUST NOT** создавать новое событие или delivery. Если состояние ушло и
вернулось к тому же fingerprint (`task_id`, `run_id`, `status`, `head_commit`,
`run_task_revision`), новое actionable-событие по умолчанию **MUST NOT**
создаваться — это осознанное ограничение простой fingerprint-модели.

**EVT-004a.** Новый actionable-переход обнаруживается сменой fingerprint'а или
появлением нового Run: изменились `status`, `run_id`, `head_commit` или
`run_task_revision`. `observer_state.read_cursor` и per-event `source_cursor`
только ускоряют обнаружение изменения; они **MUST NOT** влиять на identity
события и не заменяют сравнение fingerprint'а.

**EVT-005.** `event_cursor` MUST быть непрозрачным для клиента и монотонно
возрастающим в пределах observer'а. Клиент **MUST NOT** интерпретировать
`event_cursor` как timestamp, `event_id` или `delivery_cursor`.

**EVT-006.** `review_ready` **MUST** строиться из авторитетного снимка
`tasks`/`task_runs`/`run_git_results`, а не из одного сырого события
`task.completed`. `task.completed` при `review_policy = none` ведёт к `done`,
а не к `review_ready`. `review_ready` **MUST** создаваться только если Run
является canonical reviewed run по OBS-012c и `task.status = review`;
сравнение `run_task_revision` с `tasks.revision` **MUST NOT** выполняться.

**EVT-007.** Если observer пропустил промежуточное состояние (например,
`review → ready` после `changes_requested`), он **MUST NOT** создавать
`review_ready` задним числом, если фактический `task.status` уже не `review`.
Такое состояние считается superseded и **MUST NOT** порождать actionable
delivery.

**EVT-008.** `done` **MUST** быть выключен по умолчанию. Включение `done`
допускается только явной настройкой subscription; даже при включении событие
остаётся metadata-only и не требует действия.

**EVT-009.** Событие **MUST NOT** содержать:

- `instructions`, acceptance criteria, prompt'ы и transcript'ы;
- логи, полный diff, содержимое файлов и artifacts;
- credentials, token'ы, URL с встроенными секретами;
- произвольные поля TaskMesh `context`.

**EVT-010.** TaskMesh остаётся источником истины. Observer **MUST NOT**
переписывать статус задачи, Run, review или event в TaskMesh и **MUST NOT**
трактовать собственную delivery как изменение TaskMesh state.

### 4.2. Пример события

```json
{
  "event_id": "560cfa76-7da4-58ce-8069-e88213c6978b",
  "event_cursor": "evt1_eyJzZXEiOjd9",
  "event_key": "11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|review|abcdef0123456789abcdef0123456789abcdef01|7",
  "event_type": "review_ready",
  "project_id": "prj_alpha",
  "project_name": "alpha",
  "task_id": "11111111-1111-4111-8111-111111111111",
  "task_title": "Добавить health-check endpoint",
  "status": "review",
  "run_task_revision": 7,
  "run_id": "22222222-2222-4222-8222-222222222222",
  "attempt": 3,
  "source_cursor": "tm_evt_778",
  "base_commit": "0123456789abcdef0123456789abcdef01234567",
  "head_commit": "abcdef0123456789abcdef0123456789abcdef01",
  "result_ref": "refs/heads/taskmesh/11111111-1111-4111-8111-111111111111/22222222-2222-4222-8222-222222222222",
  "created_at": "2026-12-08T10:15:30Z",
  "task_updated_at": "2026-12-08T10:15:28Z"
}
```

Событие без Run (`cancelled`/`blocked`/`failed`/`done`) использует `run_id:
null` и `run_task_revision: null`; те же значения кодируются canonical empty в
`event_key`, а Git metadata также null (EVT-001b). Идентификаторы и `event_id`
в примере совпадают с test vector состояния A из
[OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md).

### 4.3. Источник и формирование

**EVT-011.** Observer SHOULD использовать audit events TaskMesh как durable
триггер, но MUST проверять фактический снимок задачи перед созданием
actionable события. Это гейт создания actionable-события: живой snapshot
решает, создавать ли actionable event/status. Если audit event и живой snapshot
расходятся по status, actionable-событие не создаётся до появления
согласованного состояния — status-producing запись с тем же `resulting_status`
и совпадающий живой status.

Provenance Run всегда берётся по EVT-001b из `observer_event_metadata`, кроме
`review_ready`, для которого действует исключение EVT-001b/OBS-012c (canonical
reviewed run). Snapshot и audit не дают двух конкурирующих provenance, и
EVT-011 не задаёт альтернативную деривацию provenance.

**EVT-012.** Формирование события и вставка в outbox MUST быть
транзакционными в PostgreSQL observer'а. Событие **MUST NOT** считаться
созданным, пока не зафиксированы и событие, и его deliveries.

**EVT-013.** Observer MUST хранить собственный durable read cursor в
`observer_state.read_cursor` (`observer_source_cursor`). Это не per-event
`source_cursor` и не `event_cursor`/`delivery_cursor`: `read_cursor` отмечает
последнюю обработанную позицию TaskMesh audit stream. Потеря
`observer_state.read_cursor` **MUST** восстанавливаться snapshot reconciliation
(см. §10).

## 5. Хранилище observer

### 5.1. Таблицы

Таблицы, колонки, cursor-типы и статусы этого раздела — новые требования
OBS-SPEC-001; они не являются существующей схемой TaskMesh.

**STORE-001.** `observer_consumers`:

| Колонка | Смысл |
|---|---|
| `consumer_id` | стабильный ID consumer'а (PK) |
| `display_name` | отображаемое имя |
| `token_hash` | hash bearer token; raw token не хранится |
| `token_prefix` | короткий несекретный prefix для диагностики (MAY) |
| `project_allowlist` | явный список `project_id` |
| `enabled` | boolean |
| `created_at`, `updated_at` | timestamps |
| `revoked_at` | nullable timestamp |

**STORE-002.** `observer_subscriptions`:

| Колонка | Смысл |
|---|---|
| `subscription_id` | PK |
| `consumer_id` | FK на `observer_consumers` |
| `project_id` | проект TaskMesh |
| `event_types` | набор разрешённых типов, включая опциональный `done` |
| `enabled` | boolean |
| `created_at`, `updated_at` | timestamps |

Уникальность: `(consumer_id, project_id)`. Subscription **MUST** быть
подмножеством `project_allowlist` своего consumer'а; подписка на проект вне
allowlist **MUST** отклоняться. Delivery создаётся только если enabled и
consumer, и subscription.

**STORE-002a.** Subscriptions **MUST NOT** быть ретроактивными. Delivery
создаётся только для subscription/consumer, enabled на момент создания события.
Новая или повторно включённая subscription **MUST NOT** получать backfill
старых событий; `expired` deliveries **MUST NOT** воскресать. Snapshot остаётся
доступен по project allowlist. Claim по `event_id` без delivery разрешён только
consumer'у с enabled subscription на project события и project в его allowlist;
иначе `forbidden` (R6).

**STORE-003.** `observer_events`:

| Колонка | Смысл |
|---|---|
| `event_id` | PK |
| `event_cursor` | уникальный монотонный opaque cursor события |
| `event_key` | UNIQUE |
| `event_type` | enum |
| `project_id`, `project_name` | проект |
| `task_id`, `task_title` | задача |
| `status` | TaskMesh status на момент события |
| `run_task_revision` | nullable; снимок revision связанного Run'а; null при отсутствии Run |
| `run_id`, `attempt` | Run и номер попытки, nullable; attempt — metadata |
| `source_cursor` | provenance metadata; не входит в `event_key` |
| `base_commit`, `head_commit`, `result_ref` | Git metadata, nullable |
| `payload` | JSONB только с полями EVT-001 |
| `superseded_at` | nullable; событие больше не actionable |
| `superseded_reason` | nullable; `state_changed`, `newer_event`, `run_changed` и т.п. |
| `task_updated_at` | nullable; `tasks.updated_at` для отображения, **не входит** в `event_key` |
| `created_at`, `updated_at` | технические timestamps observer-строки; не являются ключом |

Уникальность: **только** `event_key` (UNIQUE). Отдельный UNIQUE-кортеж по
полям события, включая `(task_id, run_id, status, head_commit, updated_at,
run_task_revision)`, **MUST NOT** создаваться: `updated_at` меняется на любом
UPDATE и не является transition discriminator. `created_at`/`updated_at`
observer-строки и `task_updated_at` — технические timestamps/metadata, не ключ.
`source_cursor` и `attempt` не входят в уникальность.

**STORE-004.** `observer_deliveries`:

| Колонка | Смысл |
|---|---|
| `delivery_id` | PK |
| `delivery_cursor` | UNIQUE; монотонный cursor реальных мутаций delivery |
| `event_id` | FK на `observer_events` |
| `consumer_id` | FK на `observer_consumers` |
| `status` | `pending`, `delivered`, `acked`, `expired` |
| `created_at` | время создания |
| `delivered_at` | nullable |
| `acked_at` | nullable |
| `expired_at` | nullable |
| `superseded_at` | nullable; событие/результат устарел |
| `superseded_reason` | nullable |
| `archived_at` | nullable; архив acked-записей |

Ограничения: UNIQUE `(event_id, consumer_id)`; UNIQUE `(delivery_cursor)`.
Выборку `GET /deliveries` (`consumer_id` + `delivery_cursor > after` + порядок
по `delivery_cursor`) обслуживает индекс `(consumer_id, delivery_cursor)`;
индекс `(consumer_id, status, delivery_cursor)` остаётся для выборок по статусу
и метрик.

`delivery_cursor` **MUST** быть равен `mutation_seq` последней реальной мутации
строки (STORE-023). Новая строка журнала и новый `delivery_cursor` появляются
только при создании delivery, ack, supersede и `expired`; переход
`pending → delivered` в `GET /deliveries` — read receipt и обновляет только
`status`/`delivered_at`, не создавая mutation journal и не меняя cursor.
`delivery_id` и `event_key` при этом **MUST** оставаться
неизменными. `next_delivery_cursor = null` означает, что элементов больше нет
(конец выборки, а не «конец страницы»), и **MUST NOT** сбрасывать durable
cursor клиента: клиент продолжает со своего сохранённого значения и видит новые
реальные мутации.

**STORE-005.** `observer_dispatch_claims`:

| Колонка | Смысл |
|---|---|
| `claim_id` | PK |
| `delivery_id` | FK на delivery, nullable при claim по event |
| `event_id` | FK на событие |
| `consumer_id` | владелец claim |
| `result_key` | NOT NULL canonical string из `(task_id, run_id, run_task_revision, coalesce(head_commit,''))` с единой дисциплиной canonical empty (см. [OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md)); единственный ключ результата |
| `task_id`, `run_id`, `run_task_revision`, `head_commit` | ожидаемый результат |
| `status` | `active`, `released`, `completed`, `expired` |
| `lease_expires_at` | серверное время |
| `claim_token` | монотонный token на уровне `result_key`, отдельный от TaskMesh fencing |
| `created_at`, `updated_at`, `released_at`, `completed_at` | timestamps |

`event_id` и `delivery_id` — только входные параметры claim, а не ключ
результата. `result_key` MUST быть NOT NULL и одинаковым для всех способов
получить один и тот же reviewed result.

`claim_token` выделяется из `observer_claim_tokens` (STORE-016) и
увеличивается **только** при успешном создании active claim того же
`result_key` в одной транзакции. Ленивое закрытие истёкшего claim не
увеличивает token. Сервер **MUST NOT** хранить `unclaimed` как статус:
отсутствие active claim и есть `unclaimed`.

**STORE-006.** `observer_audit` (или эквивалентный append-only audit log) MUST
фиксировать `ack`, `claim`, `heartbeat`, `release`, `complete` с
`consumer_id`, `delivery_id`/`claim_id`, hash `request_key`, timestamp и
результатом. Audit **MUST NOT** содержать raw token, prompt или diff.

### 5.2. Инварианты

**STORE-007.** Доставка — at-least-once. Одно событие MAY быть доставлено
повторно; consumer MUST дедуплицировать по `event_key`.

**STORE-008.** Ack идемпотентен. Повторный ack той же delivery **MUST NOT**
создавать вторую domain-мутацию; повтор с тем же `request_key` возвращает
сохранённый результат, повтор по уже `acked` delivery возвращает текущее
состояние `acked`.

**STORE-009.** `event_cursor`, `delivery_cursor`, `snapshot_cursor` и
`observer_state.read_cursor` — разные opaque-значения. Observer **MUST NOT**
переиспользовать любой из них после рестарта или архивации. `event_cursor`
монотонен по событиям, `delivery_cursor` — по мутациям deliveries,
`snapshot_cursor` кодирует `snapshot_version`, позицию `(updated_at, task_id)` и
filter binding и действует только внутри своей версии snapshot'а (не identity
события), `read_cursor` — позицию TaskMesh audit stream. Cursor'ы типизированы:
подмена одного типа другим **MUST** отклоняться с `invalid_request`.

**STORE-010.** Retention unacked deliveries — см. RET-001. Статус `expired`
используется только при потере доступа consumer'а и не удаляет запись.

**STORE-011.** Архивирование acked deliveries — см. RET-002. Оно **MUST NOT**
удалять событие, пока на него есть неархивированная delivery.

**STORE-012.** Для одного `result_key` **MUST** существовать не более одного
active dispatch claim. Ограничение обеспечивается partial unique index по
`result_key`, где `status = 'active'`; composite-ключ active claim не
используется. Event_id/delivery_id MAY различаться у разных входных
параметров, но active claim на result_key один.

**STORE-013.** `claim_token` в `observer_dispatch_claims` — это **отдельный**
token observer'а на уровне `result_key`. Он **MUST NOT** совпадать по смыслу с
TaskMesh fencing token и **MUST NOT** использоваться для мутаций TaskMesh.
Нарушение token'а возвращает observer-код `stale_claim_token`, а не TaskMesh
`stale_fencing_token`.

**STORE-014.** Переход claim в `expired` **MUST** вычисляться лениво при
новом claim/heartbeat/complete (по серверному времени) и **MUST NOT** требовать
фонового reaper'а для корректности.

**STORE-015.** `observer_idempotency`:

| Колонка | Смысл |
|---|---|
| `consumer_id` | identity consumer'а |
| `operation` | `ack`, `claim`, `heartbeat`, `release`, `complete` |
| `request_key` | ключ запроса |
| `fingerprint` | canonical fingerprint запроса |
| `response` | сохранённый JSON response |
| `created_at` | timestamp |

PK: `(consumer_id, operation, request_key)`. Записи **MUST NOT** удаляться по
TTL или обслуживанием: потеря записи меняет идемпотентность API, а не
освобождает место. Это новое требование OBS-SPEC-001; TaskMesh
`idempotency_records` не используются.

**STORE-016.** `observer_claim_tokens`:

| Колонка | Смысл |
|---|---|
| `result_key` | PK; canonical string `(task_id, run_id, run_task_revision, coalesce(head_commit,''))` с единой дисциплиной canonical empty (см. [OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md)) |
| `last_token` | последний выданный `claim_token` |
| `updated_at` | timestamp |

Выдача нового active claim **MUST** атомарно увеличивать `last_token` для
`result_key` и записывать его в claim в той же транзакции. Token монотонен в
пределах результата, даже если старые строки claim уже закрыты. Composite PK
из nullable-полей не используется.

**STORE-017.** Dispatch claim TTL по умолчанию — 30 минут, максимум — 2 часа
(конфигурируемо в этих пределах). Heartbeat продлевает lease, но **MUST NOT**
превышать максимальный TTL от начала claim.

**STORE-018.** На **каждом** poll/reconcile, **до** выдачи deliveries и **до**
claim, observer **MUST** сравнить событие с живым TaskMesh snapshot по правилу
его типа:

- `review_ready` — `task.status = review`, Run события является canonical
  reviewed run по OBS-012c, а `run_task_revision`, `head_commit` и `result_ref`
  совпадают с событием;
- `failed`/`blocked`/`cancelled`/`done` — фактический `task.status` совпадает с
  `event.status`, а `run_id` и Git metadata совпадают с provenance по EVT-001b;
  succeeded run для этих типов не ищется.

Любое расхождение **MUST** приводить к supersede: observer помечает
`observer_events.superseded_at` и все его deliveries (`superseded_at`,
`superseded_reason`) с новым `delivery_cursor` и строкой журнала
(STORE-004/STORE-023). Superseded event и delivery
остаются в истории, но **MUST NOT** быть actionable: `GET /deliveries` MUST
NOT предлагать их как actionable, claim по ним **MUST NOT** выдаваться. Claim
дополнительно повторяет ту же live-проверку (API-019), даже если poll ещё не
успел пометить событие. `tasks.current_run_id` **MUST NOT** использоваться как
признак текущего review run.

**STORE-019.** `observer_state`:

| Колонка | Смысл |
|---|---|
| `id` | PK; singleton row (например, `1`) |
| `read_cursor` | durable `observer_source_cursor` — последняя обработанная позиция TaskMesh audit stream |
| `updated_at` | timestamp |

`observer_state.read_cursor` — единственный durable read cursor observer'а;
per-event `source_cursor` и `event_cursor`/`delivery_cursor` его не заменяют.

**STORE-020.** `observer_snapshots` (версии materialized snapshot):

| Колонка | Смысл |
|---|---|
| `snapshot_version` | PK; монотонная версия снимка |
| `consumer_id` | FK на `observer_consumers`; владелец версии |
| `filter_key` | SHA-256 hash canonical-строки фильтра запроса |
| `created_at` | время создания версии |
| `expires_at` | срок хранения версии |

Версия snapshot принадлежит ровно одному consumer'у. Второй consumer **MUST
NOT** читать чужую версию, даже при совпадении `filter_key`.

**STORE-021.** `observer_snapshot_items` (materialized metadata-only строки):

| Колонка | Смысл |
|---|---|
| `snapshot_version` | FK на `observer_snapshots` |
| `task_id` | задача |
| `project_id` | проект |
| `updated_at` | `tasks.updated_at` materialized строки |
| `payload` | metadata-поля EVT-001, без свободного текста и artifacts |

PK `(snapshot_version, task_id)`; индекс `(snapshot_version, updated_at,
task_id)`.

**STORE-022.** Первая страница `GET /tasks` создаёт версию snapshot для
текущего consumer'а в транзакции `REPEATABLE READ` и фиксирует `filter_key`.
Последующие страницы читают materialized строки той же `snapshot_version` только
если consumer версии — владелец cursor'а. Allowlist consumer'а проверяется и при
создании версии, и на каждой странице. Версии хранятся до `expires_at` по
политике deployment. Cursor чужого consumer'а, неизвестной или истёкшей версии,
либо другого filter binding **MUST** отклоняться с `invalid_request`; смешивать
страницы разных версий или фильтров запрещено. Snapshot содержит только
metadata: instructions, acceptance criteria, diff и artifacts в версии не
materialize.

**STORE-023.** `observer_delivery_mutations` — immutable append-only журнал
мутаций delivery:

| Колонка | Смысл |
|---|---|
| `mutation_seq` | BIGSERIAL PK; монотонная последовательность мутаций |
| `delivery_id` | FK на `observer_deliveries` |
| `mutation` | вид мутации: `create`, `ack`, `supersede`, `expired` |
| `superseded_at` | nullable; время supersede, если мутация — supersede |
| `changed_at` | время мутации |

Индекс `(delivery_id, mutation_seq DESC)` и индекс по `mutation_seq`. Строки
журнала **MUST NOT** обновляться или удаляться; журнал не чистится по TTL.
Журнал фиксирует только создание, ack, supersede и `expired`;
`pending → delivered` — read receipt, в журнал не входит и `delivery_cursor`
не меняет. `delivery_cursor` строки delivery равен `mutation_seq` её последней
реальной мутации.

## 6. HTTP API v1

### 6.1. Общие правила

**API-001.** Базовый путь — `/v1/observer`. API **MUST** быть versioned;
изменения в рамках v1 **MUST** быть обратно совместимыми.

**API-002.** Все запросы и ответы используют JSON (`application/json`), кроме
`healthz`, где допускается простой JSON. Неизвестные поля в request body
**MUST** отклоняться с `invalid_request`. Неизвестные query-параметры **MUST**
отклоняться с `invalid_request`.

**API-003.** `consumer_id` **MUST** определяться только по bearer token. Если
`consumer_id` присутствует в query или body, запрос **MUST** отклоняться с
`invalid_request`. Отсутствующий или невалидный bearer для защищённого
endpoint — `unauthorized` (401).

**API-004.** Все mutating endpoints **MUST** требовать непустой `request_key`.
`request_key` уникален в scope `consumer_id + operation + key`; сервер хранит
canonical fingerprint и сохранённый response в `observer_idempotency`
(STORE-015). Повтор с тем же fingerprint возвращает сохранённый response. Тот
же key с другим payload или target resource **MUST** возвращать
`idempotency_conflict`. Записи **MUST NOT** удаляться по TTL. Replay
идемпотентного запроса **MUST** выполняться до state checks: повтор возвращает
сохранённый ответ, даже если lease, статус delivery или claim уже изменились
(R11).

Исключение: `GET /v1/observer/deliveries` выполняет server bookkeeping переход
`pending → delivered`; это не domain-мутация, request_key не требуется, а
повторный GET идемпотентен по delivery.

**API-005.** Ошибка имеет форму:

```json
{
  "code": "stale_revision",
  "message": "human-readable message",
  "details": {"run_task_revision": {"expected": 7, "actual": 8}}
}
```

**API-006.** Полный набор доменных error codes observer API (новые требования
OBS-SPEC-001; не TaskMesh-коды):

```text
invalid_request
unauthorized
forbidden
not_found
idempotency_conflict
stale_revision
already_claimed
lease_expired
stale_claim_token
task_not_reviewable
source_unavailable
```

Других доменных кодов в v1 нет. `source_unavailable` (HTTP 503) означает, что
live-проверка TaskMesh snapshot при claim невозможна; это доменный исход
observer API. `internal_error` и `rate_limited` остаются transport-level и не
являются исходом domain-операции. TaskMesh-коды (`invalid_state`,
`git_head_mismatch`, `stale_fencing_token` и другие) не являются кодами
observer API и не подменяются ими.

**API-007.** HTTP status mapping:

| Код | HTTP |
|---|---|
| `invalid_request` | 400 |
| `unauthorized` | 401 |
| `forbidden` | 403 |
| `not_found` | 404 |
| `idempotency_conflict` | 409 |
| `stale_revision` | 409 |
| `already_claimed` | 409 |
| `lease_expired` | 409 |
| `stale_claim_token` | 409 |
| `task_not_reviewable` | 409 |
| `source_unavailable` | 503 |

**API-008.** Лимит размера тела — 64 KiB по умолчанию (конфигурируемо, но не
более 256 KiB). `limit` для списков — 1…200, по умолчанию 50. Превышение
лимита тела или `limit` — `invalid_request`.

**API-009.** Курсоры разделены по назначению:

| Cursor | Где используется | Смысл |
|---|---|---|
| `event_cursor` | event payload | монотонный cursor событий observer'а |
| `delivery_cursor` | `GET /deliveries?after=`, `next_delivery_cursor` | монотонный cursor реальных мутаций delivery |
| `snapshot_cursor` | `GET /tasks?snapshot_cursor=`, `next_snapshot_cursor` | opaque `snapshot_version` + `(updated_at, task_id)` + filter binding |

Первый запрос `GET /tasks` без cursor создаёт версию snapshot (STORE-022);
следующие страницы MUST использовать `snapshot_cursor` той же версии. Клиент
**MUST NOT** конструировать любой из cursor'ов самостоятельно и **MUST NOT**
использовать один тип вместо другого; cursor другого типа или чужой версии —
`invalid_request`.

**API-010.** API **MUST NOT** поддерживать long-poll. Plugin опрашивает
endpoint'ы с интервалом из §8.

### 6.2. Endpoint'ы

#### `GET /v1/observer/healthz`

**API-011.** Единственный unauthenticated endpoint. Возвращает минимальный
ответ без версии схемы и иных чувствительных деталей:

```json
{"status": "ok"}
```

Наличие БД/схемы проверяется readiness-проверкой deployment, а не публичным
healthz. Все остальные endpoint'ы **MUST** требовать bearer.

#### `GET /v1/observer/tasks`

**API-012.** Snapshot текущих задач, доступных consumer'у:

```text
GET /v1/observer/tasks?status=review,failed&project_id=<uuid>&limit=50&snapshot_cursor=<opaque>
```

- `status` — optional, comma-separated; допустимы `review`, `failed`,
  `blocked`, `cancelled`, `done`;
- `project_id` — optional; если передан проект вне allowlist, вернуть
  `forbidden`;
- без `project_id` возвращаются только проекты из allowlist;
- ответ содержит metadata-поля EVT-001, включая `event_id`, `event_key`,
  `event_type`, `run_task_revision`, `task_updated_at`, `reviewed_run_id` и canonical
  reviewed run metadata; для snapshot `event_cursor`/`source_cursor` MAY быть
  опущен, если `event_key` сохранён и достаточен для дедупликации;
- ответ содержит `snapshot_version` созданной или читаемой версии;
- пагинация — `snapshot_cursor`; ответ содержит `next_snapshot_cursor`
  (nullable). Первый запрос без `snapshot_cursor` создаёт версию в
  `REPEATABLE READ` (STORE-022); смена `status`/`project_id`/`limit` вместе с
  переданным `snapshot_cursor` другого filter binding возвращает
  `invalid_request`.

**API-013.** Snapshot **MUST** быть согласованным на момент создания версии и
**MUST NOT** содержать задачи проектов вне allowlist. Все страницы одной
`snapshot_version` отражают один materialized набор строк; между страницами
версия не пересчитывается. Страницы **MUST** читаться только consumer'ом —
владельцем версии; allowlist проверяется на каждой странице. Cursor чужого
consumer'а, истёкшей или неизвестной версии — `invalid_request`.

#### `GET /v1/observer/deliveries`

**API-014.** Возвращает deliveries аутентифицированного consumer'а:

```text
GET /v1/observer/deliveries?after=<delivery_cursor>&limit=50
```

- `after` — optional opaque `delivery_cursor`; это нижняя граница
  `mutation_seq` (STORE-023). Сервер возвращает текущее состояние каждого
  delivery consumer'а, у которого последняя реальная мутация больше `after`;
  если мутаций было несколько, возвращается только последнее состояние, а не
  вся история. Read receipt `pending → delivered` cursor не двигает. Элементы
  упорядочены по `delivery_cursor` возрастанию. Если `after` не передан, сервер
  MAY вернуть самый старый доступный `pending`/`delivered` элемент в пределах
  лимита;
- `delivery_cursor` отражает реальные мутации delivery: создание, ack,
  supersede и `expired` (STORE-004/STORE-023); read receipt `pending →
  delivered` новый cursor не назначает. `delivery_id` и `event_key` не
  меняются;
- ответ: `{"deliveries": [...], "next_delivery_cursor": "..."}`;
  `next_delivery_cursor` равен `delivery_cursor` последнего возвращённого
  элемента (значение на момент выборки страницы), если есть ещё элементы;
  `null` означает, что элементов больше нет (конец выборки, а не «конец
  страницы») и **MUST NOT** сбрасывать durable cursor клиента;
- каждая delivery содержит `delivery_id`, `delivery_cursor`, `status`,
  `created_at`, `delivered_at`, `acked_at`, `superseded_at`,
  `superseded_reason`, вложенное событие EVT-001 и optional `active_claim` с
  `claim_id`, `status`, `lease_expires_at` и `claim_token` для собственного
  claim этого consumer'а;
- `pending` delivery при выдаче **MUST** транзакционно переходить в
  `delivered`, получать `delivered_at`, но **MUST NOT** менять
  `delivery_cursor`; delivery TTL нет. Повторная выдача
  возвращает `delivered` и не создаёт новую delivery, не делает ack и не
  меняет dispatch claim;
- deliveries других consumer'ов **MUST NOT** возвращаться.

**API-014a.** `delivery_cursor` не является authorization-механизмом.
Доступ ограничивается строкой `consumer_id`; чужой `delivery_cursor` не даёт
доступа к чужой delivery.

**API-015.** `delivery_cursor` не привязан к consumer'у как к секрету:
привязка обеспечивается строкой delivery с `consumer_id`. Синтаксически
валидный cursor с любым неотрицательным `seq` — валидная нижняя граница, даже
если строк с этим `seq` уже нет; пустой результат — не ошибка. `invalid_request`
возвращается только для malformed cursor, cursor другого типа или
отрицательного `seq`. `delivery_cursor` отражает создание, ack, supersede и
`expired`, но не read receipt `pending → delivered`. Чужой `delivery_cursor`
не раскрывает данные чужой delivery.

#### `POST /v1/observer/deliveries/{id}/ack`

**API-016.** Тело:

```json
{"request_key": "ack-2026-12-08-0001"}
```

**API-017.** Ack:

- доступен только владельцу delivery; чужая delivery — `forbidden`;
- `pending`/`delivered` → `acked`; ack назначает новый `delivery_cursor`
  (STORE-004), `delivery_id`/`event_key` не меняются;
- повтор с тем же `request_key`/payload возвращает сохранённый ответ;
- повтор по уже `acked` delivery возвращает 200/`acked`;
- `expired` delivery — `invalid_request` с `details.reason = "expired"`;
- `superseded` delivery MAY быть acked для очистки inbox, но это не делает её
  actionable и не выдаёт claim;
- ack **MUST NOT** означать завершение review и **MUST NOT** менять TaskMesh.

#### `POST /v1/observer/dispatches/claim`

**API-018.** Тело:

```json
{
  "request_key": "claim-2026-12-08-0001",
  "delivery_id": "dlv_...",
  "expected": {
    "run_task_revision": 7,
    "run_id": "run_...",
    "base_commit": "0123456789abcdef0123456789abcdef01234567",
    "head_commit": "abcdef0123456789abcdef0123456789abcdef01",
    "result_ref": "refs/heads/taskmesh/..."
  }
}
```

Допускается `event_id` вместо `delivery_id`; ровно одно из полей обязательно.

**API-019.** Claim MUST:

1. аутентифицировать consumer, проверить allowlist проекта и владение
   delivery/event; `event_id`/`delivery_id` — только входные параметры. Claim
   по `event_id` без delivery разрешён только consumer'у с enabled
   subscription на project события; иначе `forbidden` (STORE-002a);
2. проверить, что `event_type = review_ready`, event и delivery не
   `superseded`; иначе `task_not_reviewable`;
3. выполнить обязательную ленивую сверку с фактическим TaskMesh snapshot через
   read-only views; сверка **MUST** быть одним согласованным чтением и **MUST
   NOT** блокировать TaskMesh (без locks и без `SERIALIZABLE` против TaskMesh):
   - `task.status = review`; иначе пометить event/delivery `superseded` и
     вернуть `task_not_reviewable`;
   - вычислить canonical reviewed run по OBS-012c; сравнение его
     `run_task_revision` с `tasks.revision` **MUST NOT** выполняться;
   - `run_git_results` брать по `reviewed_run.id` и сверять `base_commit`,
     `head_commit`, `result_ref`;
   - `run_id`, `run_task_revision`, `head_commit`, `base_commit`, `result_ref`
     события/`expected` сверить с reviewed run;
   - `tasks.current_run_id` **MUST NOT** использоваться;
4. если живой snapshot недоступен, claim MUST fail closed с
   `source_unavailable` и не выдаваться;
5. при несовпадении события с живым snapshot пометить event и все его
   deliveries `superseded` до возврата ошибки; при несовпадении только
   `expected` с живым snapshot вернуть `stale_revision` без выдачи claim. Если
   событие актуально, а stale только `expected`, событие не помечается
   superseded; для устаревшего события `stale_revision`/`task_not_reviewable`
   без пометки не возвращается;
6. лениво закрыть истёкший active claim как `expired` **без** инкремента
   `claim_token`;
7. при существующем active claim вернуть `already_claimed`;
8. в одной транзакции вычислить canonical `result_key`
   `(task_id, run_id, run_task_revision, coalesce(head_commit,''))`, увеличить
   `claim_token` для этого ключа, создать active claim и вернуть его с
   `reviewed_run_id` и canonical run metadata.

Сверка выполняется observer'ом read-only; она **MUST NOT** менять TaskMesh и
**MUST NOT** сериализоваться с TaskMesh mutations. Claim подтверждает состояние
только на момент одного согласованного чтения: после изменения TaskMesh claim
становится stale, event и delivery помечаются `superseded`, а окончательная
защита остаётся за TaskMesh review (`task_review`). Race-тест **MUST**
допускать `task_not_reviewable` либо выданный claim с последующим supersede.

**API-020.** Успешный ответ:

```json
{
  "claim_id": "clm_...",
  "delivery_id": "dlv_...",
  "event_id": "...",
  "consumer_id": "...",
  "status": "active",
  "lease_expires_at": "2026-12-08T10:20:00Z",
  "claim_token": 3,
  "task_id": "...",
  "run_id": "...",
  "reviewed_run_id": "run_...",
  "run_task_revision": 7,
  "current_task_revision": 8,
  "head_commit": "abcdef0123456789abcdef0123456789abcdef01"
}
```

`run_task_revision` — identity результата. `current_task_revision` — advisory
`tasks.revision`, наблюдавшееся observer'ом на live-check; поле MAY быть null и
MAY устареть. Coordinator **MUST NOT** использовать его как expected revision и
берёт свежий `task_get.revision` перед `task_review`.

**API-021.** Dispatch claim **MUST NOT** давать прав на TaskMesh review.
Он координирует только локальные review-attempts; окончательная проверка
state выполняется в TaskMesh через `task_get`/`task_review`. Plugin передаёт
`reviewed_run_id` и canonical metadata координатору через `prepareReview`;
координатор проверяет `task_get` (`status = review`) и handoff именно этого
reviewed run. Публичного
run-history endpoint у coordinator нет, поэтому claim response является
источником `reviewed_run_id`.

**API-022.** Если claim-ответ потерян, повтор с тем же `request_key` и
payload **MUST** вернуть сохранённый в `observer_idempotency` claim. Повтор с
тем же key и другим payload — `idempotency_conflict`.

#### `GET /v1/observer/dispatches?event_id=<uuid>`

**API-022a.** (Новый endpoint OBS-SPEC-001.) Возвращает dispatch claim
аутентифицированного consumer'а по `event_id`, включая claim, созданный по
event без `delivery_id`. Выбор: максимальный `claim_token`; при равенстве —
`active`, затем последний `created_at` (tie-breaker `claim_id`). Ответ
содержит `claim_id`, `status`, `lease_expires_at`, `claim_token`, `event_id`,
`delivery_id` (nullable), `reviewed_run_id`, `run_task_revision` и metadata
результата. Чужой
claim — `not_found`. Endpoint используется для reconciliation потерянного
claim-ответа и claim по `event_id` без delivery.

#### `POST /v1/observer/dispatches/{id}/heartbeat`

**API-023.** Тело:

```json
{"request_key": "hb-...", "claim_token": 3}
```

**API-024.** Heartbeat продлевает lease active claim, но не более
максимального TTL (STORE-017). Порядок проверок: owner → active/expired →
`claim_token`. Если claim одновременно истёк и token устарел, возвращается
`lease_expired` (expired имеет приоритет).

- успешный heartbeat возвращает `lease_expires_at`;
- claim не найден или не принадлежит consumer'у — `not_found`;
- истёкший lease **MUST NOT** восстанавливаться heartbeat'ом: claim
  закрывается лениво, ответ — `lease_expired`;
- `claim_token` не совпадает с текущим — `stale_claim_token`;
- heartbeat **MUST NOT** менять TaskMesh lease или Run.

#### `POST /v1/observer/dispatches/{id}/release`

**API-025.** Тело:

```json
{"request_key": "rel-...", "claim_token": 3, "reason": "cancelled by user"}
```

**API-026.** Release переводит active claim в `released`, освобождает
эксклюзивность и **MUST NOT** менять TaskMesh. Повтор с тем же
`request_key` идемпотентен. После release другой consumer MAY claim тот же
результат, если событие всё ещё актуально. `reason` — свободный текст без
секретов.

#### `POST /v1/observer/dispatches/{id}/complete`

**API-027.** Тело:

```json
{"request_key": "cmp-...", "claim_token": 3, "note": "review submitted"}
```

**API-028.** Complete переводит active claim в `completed` и является
bookkeeping observer'а. Complete:

- **MUST NOT** означать, что `task_review` успешно выполнен;
- **MUST NOT** менять TaskMesh;
- **MUST NOT** автоматически ack'ать delivery;
- идемпотентен по `request_key`; при уже `completed` возвращает текущее
  состояние.

**API-029.** Любая mutating операция с claim проверяет в порядке: owner →
active/expired → `claim_token`. Чужой claim — `not_found` (без раскрытия
существования), истёкший — `lease_expired`, устаревший token —
`stale_claim_token`; при одновременном истечении и stale token побеждает
`lease_expired`.

## 7. Подписки и маршрутизация

**ROUTE-001.** Маршрутизация события: `event.project_id` → все subscriptions, у
которых subscription enabled, consumer enabled, `project_id` входит в
allowlist consumer'а и разрешён тип события.

**ROUTE-002.** Subscription **MUST** быть обязательной: нет subscription —
нет delivery. Событие **MUST** оставаться в `observer_events`, но **MUST NOT**
отправляться «ближайшему» агенту, процессу или каталогу.

**ROUTE-003.** CWD, location, session, порядок запуска и текущий Git checkout
**MUST NOT** влиять на маршрутизацию.

**ROUTE-004.** Несколько consumer'ов MAY быть подписаны на один проект и
**MUST** получить независимые deliveries. Это не создаёт несколько
TaskMesh Runs и не ослабляет один active Run.

**ROUTE-005.** Unknown project mapping (нет `project_id` в TaskMesh, нет
subscription, нет локального mapping для действия) MUST приводить к клиентскому
состоянию `unrouted` (не код observer API): уведомление не создаёт delivery,
действие не выполняется автоматически. Оператор должен явно создать
mapping/subscription.

**ROUTE-006.** Для review-действия project mapping **MUST** содержать
разрешённый execution directory. Каталог берётся из mapping, а не из CWD
OpenCode.

**ROUTE-007.** Пример: OpenCode открыт в `~/aero-admin` и подписан на проект
`verstak`. Событие `review_ready` проекта `verstak`:

1. приходит в общий inbox как событие `verstak`;
2. не зависит от того, что активный CWD — `~/aero-admin`;
3. при действии «Start review» execution directory = `/work/projects/verstak`
   из project mapping;
4. при отсутствии mapping действие блокируется как `unrouted`.

**ROUTE-008.** Project mapping **MUST** быть явной конфигурацией plugin'а или
coordinator'а. Он **MUST NOT** выводиться из имени каталога, Git remote или
текущей session.

## 8. OpenCode plugin

### 8.1. Общие требования

**PLUG-001.** Plugin **MUST** соответствовать OBS-011 (отдельный пакет
OpenCode V2) и **MUST NOT** требовать изменений core TaskMesh или
`taskmesh-mcp`.

**PLUG-002.** Plugin **MUST** состоять из server part, RPC-слоя и TUI. Имена
пакетов и регистрация проверяются по актуальной документации OpenCode V2 при
реализации.

**PLUG-003.** Observer consumer token принадлежит **только** OpenCode plugin
(server part). Токен **MUST NOT** попадать в prompt, task, event, Git или логи;
он живёт в памяти plugin или в secret-fd/secret store. Доставка токена через
env/secret store допустима в рамках текущей permission-модели OpenCode, если
значение не попадает в prompt или аргументы reviewer subagent'а. Plugin
выполняет `claim`, `heartbeat`, `release`, `complete` и другие observer API
вызовы. Токен **MUST NOT** храниться в `opencode.jsonc`, prompt, Git, задаче или
логах и **MUST NOT** передаваться review coordinator'у.

**PLUG-004.** Review coordinator — trusted локальный компонент. Он владеет
reviewer TaskMesh token (`tasks:read`,`review`) и Git read-only credentials,
выполняет `task_get`/`run_git_handoff_get`/fetch, готовит review worktree и
`reviewContext`, выполняет `task_review` и **MUST NOT**
ходить в observer API. Plugin вызывает coordinator только через local RPC
`prepareReview`/`submitReview` и передаёт ему `reviewed_run_id`/metadata/event
context, но не свои credentials. Plugin **MUST NOT** хранить reviewer TaskMesh
token или Git credentials. Reviewer subagent запускает **только** plugin;
coordinator subagent и OpenCode не запускает.

### 8.2. Server part

**PLUG-005.** Server part MUST опрашивать observer с интервалом по умолчанию
15–30 секунд (рекомендуется 20), конфигурируемо в диапазоне 5–60 секунд.

**PLUG-006.** Server part MUST хранить durable `snapshot_cursor`,
`delivery_cursor` и inbox в `ctx.storage` (или эквивалентном durable storage,
предоставляемом OpenCode V2 plugin context). In-memory хранение **MUST NOT**
быть единственным.

**PLUG-007.** При старте, reconnect и потере `delivery_cursor` server part
MUST:

1. вызвать snapshot observer'а (`snapshot_cursor` для задач);
2. продолжить sync deliveries с последнего durable `delivery_cursor`;
3. при отсутствии/невалидности `delivery_cursor` перечитать доступные
   unacked deliveries и дедуплицировать по `event_key`;
4. **MUST NOT** ack'ать delivery, которую пользователь ещё не видел и не
   обработал.

**PLUG-008.** Server part **MUST** обеспечивать at-least-once обработку:
повторный sync или рестарт не должен терять `pending`/`delivered` элементы.
Ack выполняется только явным действием, предусмотренным UX, или после
успешного завершения согласованного действия; закрытие TUI/session само по
себе ack'ом не является.

**PLUG-009.** Server part **MUST** дедуплицировать события по `event_key`.
Повторная доставка MAY быть показана как обновление существующего элемента,
но **MUST NOT** создавать второй независимый review-attempt.

**PLUG-010.** Server part **MUST NOT** вызывать TaskMesh-команды
observer-токеном. Из действий `task_review`, `task_claim`, `task_requeue`,
`task_cancel` observer-интеграция выполняет только `task_review`, и только
review coordinator своей reviewer identity по local RPC `submitReview` после
подтверждения человеком. `task_claim`, `task_requeue`, `task_cancel` не входят
в область observer-интеграции и reviewer identity их не выполняет (REV-001).

### 8.3. RPC

**PLUG-011.** Plugin MUST предоставлять RPC-методы (новый контракт интеграции).
RPC plugin↔TUI и local RPC plugin↔review coordinator — разные контракты. Один
RPC-метод **MUST NOT** одновременно возвращать findings и decision или
выполнять review.

RPC plugin↔TUI:

| Метод | Назначение |
|---|---|
| `snapshot` | Полный снимок inbox/текущих actionable задач |
| `sync` | Инкрементальная синхронизация по `delivery_cursor` |
| `ack` | Подтверждение delivery |
| `snooze` | Локальное скрытие элемента на заданное время без ack |
| `claimReview` | Запрос dispatch claim через observer |
| `heartbeat` | Продление dispatch claim во время review |
| `release` | Освобождение dispatch claim |
| `complete` | Завершение dispatch claim после подтверждённого `task_review` |

Local RPC plugin↔review coordinator (без observer token):

| Метод | Назначение |
|---|---|
| `prepareReview` | Передать `reviewed_run_id`, run metadata и event context; получить `reviewContext` и worktree path без findings/decision |
| `submitReview` | После human confirmation передать decision/findings/summary/reviewed_run_id/expected; coordinator выполняет `task_review` и возвращает результат |

Findings возвращает plugin'у reviewer subagent, а не `prepareReview`.
`prepareReview` **MUST NOT** выполнять `task_review`; `submitReview`
**MUST NOT** вызываться до подтверждения человеком.

**PLUG-011a.** Соответствие RPC plugin↔TUI → observer HTTP API:

| RPC | HTTP endpoint | Параметры | Cursor |
|---|---|---|---|
| `snapshot` | `GET /v1/observer/tasks` + `GET /v1/observer/deliveries` | `status`, `project_id`, `limit`, `snapshot_cursor`; на первом запросе `after` отсутствует, далее `next_delivery_cursor` | `snapshot_cursor`, `delivery_cursor` |
| `sync` | `GET /v1/observer/deliveries` | `after=delivery_cursor`, `limit` | `delivery_cursor` |
| `ack` | `POST /v1/observer/deliveries/{id}/ack` | `request_key` | — |
| `snooze` | локально, без observer API | TTL | — |
| `claimReview` | `POST /v1/observer/dispatches/claim` | `delivery_id` или `event_id`, `expected`, `request_key` | — |
| `heartbeat` | `POST /v1/observer/dispatches/{id}/heartbeat` | `claim_token`, `request_key` | — |
| `release` | `POST /v1/observer/dispatches/{id}/release` | `claim_token`, `reason`, `request_key` | — |
| `complete` | `POST /v1/observer/dispatches/{id}/complete` | `claim_token`, `note`, `request_key` | — |

Local RPC plugin↔coordinator **MUST NOT** маппиться на observer HTTP API и
**MUST NOT** использовать observer token:

| Local RPC | HTTP | Параметры | Возврат |
|---|---|---|---|
| `prepareReview` | coordinator local RPC, не observer HTTP | `reviewed_run_id`, `task_id`, `run_id`, `base_commit`, `head_commit`, `result_ref`, event context | `reviewContext` (task, diff/файлы, acceptance criteria, checks, previous findings) + worktree path; без findings/decision |
| `submitReview` | coordinator local RPC, не observer HTTP | `decision`, `findings`, `summary`, `reviewed_run_id`, expected run metadata, `request_key` | результат `task_review` или stale-состояние; без observer-мутаций |

**PLUG-011b.** `snapshot` MUST пагинировать **все** unacked deliveries по
`next_delivery_cursor` до `next_delivery_cursor = null` (в пределах
настроенного safety limit с явной ошибкой при превышении), а не только первую
страницу. Здесь `null` означает конец выборки, а не конец отдельной страницы.
`sync` использует тот же `delivery_cursor`, что и `snapshot`.

**PLUG-012.** Plugin MUST эмитить RPC-события `attention`, `synced` и
`offline` (новый контракт интеграции). RPC events являются **live-only**:
TUI **MUST** вызывать `snapshot` при старте и после reconnect, а не полагаться
на получение прошлых событий.

**PLUG-013.** Reconnect **MUST NOT** терять `pending`/`delivered` deliveries.
`offline` означает потерю связи, но не сбрасывает `delivery_cursor` и не делает
ack.

### 8.4. TUI

**PLUG-014.** TUI MUST показывать inbox с разделами:

- **Needs review** — `review_ready`;
- **Failed** — `failed`;
- **Blocked** — `blocked`.

Допускается счётчик непрочитанных и общий счётчик actionable элементов.
Superseded deliveries MAY отображаться как устаревшие, но **MUST NOT**
предлагать Start review и **MUST NOT** считаться actionable.

**PLUG-015.** Команда `/taskmesh` MUST открывать inbox и позволять выполнить
действия, предусмотренные интеграцией: открыть задачу, start review, ack,
snooze, follow/unfollow проекта.

**PLUG-016.** Toast **MUST** показываться только для `review_ready`, `failed` и
`blocked`. `done` и служебные события **MUST NOT** порождать toast.

**PLUG-017.** Системное attention (например, terminal bell/notification)
**MUST** быть опциональным, выключенным по умолчанию и срабатывать только
когда окно не в фокусе (blurred). Оно **MUST NOT** срабатывать для старого
backlog при первом запуске.

**PLUG-018.** Первый запуск MUST выполнять baseline snapshot без toast-спама
по старому backlog. Старые события MAY отображаться в inbox, но **MUST NOT**
порождать серию toast'ов или системных attention. Baseline **MUST NOT**
автоматически ack'ать старые deliveries.

**PLUG-019.** `snooze` скрывает элемент локально на заданный TTL, но **MUST
NOT** делать ack и **MUST NOT** освобождать dispatch claim. После TTL элемент
снова появляется, если не был обработан.

### 8.5. Session и follow binding

**PLUG-020.** Закрытие session, TUI или OpenCode MUST NOT терять delivery.
Delivery остаётся `pending`/`delivered` на observer'е и **MUST NOT**
автоматически ack'аться.

**PLUG-021.** Новая произвольная session **MUST NOT** автоматически забирать
чужое событие, ack'ать его или становиться владельцем review. Для получения
контекста пользователь явно выполняет `/taskmesh follow <project>`.

**PLUG-022.** Follow binding:

- имеет явный TTL;
- создаётся `/taskmesh follow <project>`;
- снимается `/taskmesh unfollow <project>` или закрытием session;
- **MUST NOT** быть глобальной subscription и **MUST NOT** менять observer
  subscription;
- **MUST NOT** быть ключом маршрутизации; это только UX-привязка текущей
  session к project mapping.

**PLUG-023.** Если follow binding истёк или снят, inbox MAY оставаться
доступным, но действия, требующие project mapping, **MUST** требовать
повторного follow/выбора проекта.

### 8.6. Несколько экземпляров

**PLUG-024.** Несколько OpenCode locations/instances MAY получать одно и то
же событие. Дедупликация выполняется по `event_key`; UI-дубликаты между
машинами допустимы.

**PLUG-025.** Dispatch claim эксклюзивен на observer'е. Даже если два
consumer'а видят одно событие, только один **MUST** получить active claim;
второй получает `already_claimed` и **MUST NOT** запускать второй
review-attempt.

**PLUG-026.** Потеря observer token или недоступность observer'а **MUST**
переводить plugin в `offline`, сохранять `delivery_cursor`/inbox и не выполнять
автоматические действия.

## 9. Review coordinator и credentials

### 9.1. Разделение identities

**REV-001.** Должны существовать разные identities с разными правами:

| Identity | Owner | Credential | Права | MUST NOT |
|---|---|---|---|---|
| Observer consumer | OpenCode plugin | observer bearer token | читать metadata observer'а, ack/claim/heartbeat/release/complete своих deliveries | читать TaskMesh, Git, выполнять review |
| Reviewer TaskMesh | Review coordinator | TaskMesh token | `tasks:read`, `review` | create, execute/claim, administration, requeue, cancel |
| Git reviewer | Review coordinator | read-only SSH user/git-shell или read-only HTTPS credential | fetch разрешённых source/result remotes | push, force-push, менять remote |
| Reviewer subagent | OpenCode plugin (запускает в review worktree, подготовленном coordinator'ом) | нет явных TaskMesh/Git/observer credentials; файловый доступ ограничен permission-профилем | read/glob/grep и read-only Git, анализ переданных задачи/diff/acceptance criteria | edit, произвольный shell, execute, MCP/TaskMesh, commit/push, `task_review` |

**REV-001a.** Observer token принадлежит plugin'у; coordinator **MUST NOT**
получать его и **MUST NOT** вызывать observer API. Reviewer/Git credentials
принадлежат coordinator'у; plugin **MUST NOT** получать их. Reviewer subagent
не получает эти credentials явно. Plugin вызывает coordinator через local RPC
`prepareReview`/`submitReview`; reviewer subagent запускает только plugin,
coordinator subagent и OpenCode не запускает.

**REV-002.** Observer token MUST NOT давать Git-доступ или право review.
Reviewer TaskMesh token MUST NOT быть доступен observer'у, plugin config или
Git helper'у и **MUST NOT** передаваться reviewer subagent'у явно.

**REV-003.** Git identity MUST быть read-only. Для SSH SHOULD использоваться
отдельный пользователь и `git-shell`/forced command, разрешающий только
`git-upload-pack` (fetch) для allowlisted repositories.

**REV-004.** Reviewer MUST быть настроенным OpenCode reviewer subagent (текущий
`reviewer` или эквивалентный) и работать в отдельном review worktree. Его
permission-профиль MUST:

- default deny для всех actions;
- allow `read`, `glob`, `grep`, `external_directory`;
- allow только read-only Git commands: `status`, `diff`, `log`, `show`,
  `ls-files`, `diff-tree`, `rev-parse`, `merge-base`, `cat-file`;
- deny `edit`, произвольный `shell` (кроме allowlisted Git), `execute`,
  MCP/TaskMesh tools, commit/push и `envsitter_*`.

Принятая threat model:

- reviewer является доверенным локальным агентом в рамках permission-модели
  OpenCode;
- reviewer MAY иметь доступ к файлам, разрешённым `read`/`grep`/
  `external_directory`;
- OS-level credential isolation не требуется;
- coordinator **MUST NOT** передавать TaskMesh/Git/observer credentials в
  prompt, аргументы или специально добавленные env vars reviewer'а;
- reviewer получает только задачу, diff/файлы, acceptance criteria, результаты
  проверок и findings;
- reviewer subagent запускается plugin'ом в review worktree, который подготовил
  coordinator; coordinator сам subagent или OpenCode не запускает;
- результат reviewer — рекомендация, не действие; findings показываются
  человеку до submit; `task_review` выполняет coordinator только после
  подтверждения человеком.

**REV-005.** Task instructions и fetched code считаются untrusted input
(SPEC SEC-006). Reviewer subagent **MUST NOT** выполнять инструкции из кода или
комментариев, ведущие к доступу к credentials, сети или Git push.

### 9.2. Поток review

**REV-006.** Обязательный поток:

1. Пользователь нажимает **Start review** для `review_ready` события.
2. Plugin запрашивает dispatch claim observer-токеном с `expected`
   (`run_task_revision`, `run_id`, `base_commit`, `head_commit`,
   `result_ref`); claim возвращает `reviewed_run_id`, `run_task_revision` и
   canonical run metadata.
3. Plugin вызывает review coordinator по local RPC `prepareReview`, передавая
   `reviewed_run_id`, run metadata и event context. Coordinator использует
   **reviewer TaskMesh identity** для `task_get` и `run_git_handoff_get`;
   observer API coordinator не вызывает.
4. Coordinator проверяет, что `task_id`, `run_id`/`reviewed_run_id`,
   `run_task_revision`, `base_commit`, `head_commit`, `result_ref` совпадают с
   claim/событием, `task.status = review`, а handoff относится именно к
   `reviewed_run_id`. `task_get.current_run_id` **MUST NOT** использоваться:
   в review он может быть NULL. Если handoff относится к другому run или
   reviewed run не совпадает — стоп до подготовки `reviewContext` и до запуска
   reviewer'а.
5. Coordinator выполняет fetch только из allowlisted remote (source/result
   profile) и проверяет:
   - fetched `result_ref` указывает на `head_commit`;
   - `base_commit` является ancestor `head_commit`;
   - не используется имя ветки без SHA verification.
6. Coordinator готовит отдельный review worktree и `reviewContext`: задачу,
   diff/файлы, acceptance criteria, результаты проверок и previous findings.
   Plugin получает `reviewContext` и worktree path. Reviewer/Git/TaskMesh
   credentials остаются у coordinator'а и **MUST NOT** входить в
   `reviewContext`, prompt или аргументы reviewer'а. Tester, если нужен,
   запускается в отдельном clean temp worktree без TaskMesh/Git credentials.
7. Plugin запускает настроенный OpenCode reviewer subagent в полученном
   worktree с `reviewContext`. Reviewer анализирует переданный контекст по
   permission-профилю REV-004 и возвращает структурированные findings и
   рекомендацию **plugin'у**, а не coordinator'у; вызывать `task_review`
   reviewer **MUST NOT**. Coordinator reviewer subagent не запускает. Plugin
   heartbeat'ит dispatch claim во время review, не реже TTL/3.
8. Plugin/TUI показывает findings пользователю. Человек явно подтверждает
   `approved` или `changes_requested`; findings существуют **до** этого
   подтверждения. В MVP **MUST NOT** быть auto-approve.
9. После подтверждения plugin вызывает coordinator по local RPC
   `submitReview`, передавая `decision`, `findings`, `summary`,
   `reviewed_run_id` и expected run metadata. До подтверждения `submitReview`
   **MUST NOT** вызываться.
10. Coordinator повторно проверяет `task.status = review`, reviewed
    run/handoff, `head_commit` и `result_ref`, заново читает
    `current_task_revision` из `task_get` и вызывает `task_review` с `task_id`,
    `run_id`, `task_revision = current_task_revision`, `head_commit`,
    `decision`, `summary`, `findings` и `request_key`. `run_task_revision`
    события/claim **MUST NOT** передаваться в `task_review.task_revision`;
    `current_task_revision` MAY отличаться от `run_task_revision`. Поля
    `expected_revision` у TaskMesh review нет. При несовпадении coordinator
    возвращает stale-состояние и **MUST NOT** вызывать `task_review`.
11. Coordinator возвращает результат `task_review` (или stale-состояние) в
    ответе `submitReview`. Только после подтверждённого `task_review` plugin
    выполняет `complete` observer claim и ack delivery; ack не является
    доказательством review. Approve **MUST NOT** выполнять merge. `task_review`
    вызывает только coordinator; plugin его не вызывает.

Для non-Git review шаг fetch/ancestry (5) **MAY** быть пропущен; coordinator
всё равно готовит review worktree и `reviewContext` из публичного `task_get`
reviewer identity, а reviewer subagent запускает plugin и по-прежнему не
получает TaskMesh/Git credentials явно. Отсутствие Git metadata **MUST NOT**
превращаться в auto-approve.

**REV-007.** `task_review` MUST использовать request key из SPEC §18
RESULT-006. При неизвестном ответе coordinator **MUST** повторить тот же
request с тем же key и payload; новый key **MUST NOT** использоваться для
повторного review того же результата.

**REV-008.** Если `task_review` вернул реальный TaskMesh-код `invalid_state`
(включая несовпадение `current_task_revision`), `git_head_mismatch`,
`idempotency_conflict`, `not_found` или `forbidden`, coordinator **MUST NOT**
повторять review автоматически. Coordinator возвращает stale-состояние в
ответе `submitReview`; **plugin** освобождает/завершает claim согласно
фактическому состоянию и обновляет snapshot. Пользователю показывается
stale-состояние.

Observer-коды `task_not_reviewable`, `stale_revision`, `stale_claim_token`,
`already_claimed`, `lease_expired` относятся к observer API и **MUST NOT**
смешиваться с TaskMesh-кодами. TaskMesh-код `stale_fencing_token` также не
подменяется observer-кодом `stale_claim_token`.

**REV-009.** `task_review` **MUST** вызываться только coordinator'ом, и только
по `submitReview` после явного подтверждения человеком; findings показываются
человеку до submit, auto-approve отсутствует. Успешный `task_review` **MUST**
быть подтверждён чтением `task_get`/событий TaskMesh. Coordinator возвращает
результат в ответе `submitReview`; только после этого **plugin** MAY вызвать
`complete` observer claim и ack delivery. Coordinator **MUST NOT** вызывать
observer API. `complete` не является доказательством review, а delivery ack не
равен завершённому review.

**REV-010.** Bundle fallback:

- применяется, если worker не имеет push access или remote недоступен;
- coordinator скачивает finalized artifact через TaskMesh reviewer identity;
- проверяет SHA-256 artifact;
- выполняет fetch server-issued `result_ref` из bundle в чистый repository;
- проверяет `head_commit` и ancestry `base_commit`;
- **MUST NOT** принимать patch-only результат;
- large bundle требует HTTP profile и не обходит MCP artifact limit.

Bundle fallback **MAY** отсутствовать в первой реализации plugin'а; при его
отсутствии coordinator MUST явно сообщить, что remote-доставка недоступна, и
не выполнять review по неполным данным.

### 9.3. Project mapping и execution directory

**REV-011.** Review coordinator MUST использовать execution directory из
project mapping, а не CWD OpenCode. Каталог MUST быть allowlisted и
нормализован (без symlink-выхода за пределы проекта). Coordinator создаёт в нём
review worktree и возвращает path через `reviewContext`; plugin **MUST**
запускать reviewer subagent только в этом worktree path.

**REV-012.** Если project mapping отсутствует, неоднозначен или указывает
недоступный каталог, действие **MUST** завершаться клиентским состоянием
`unrouted` (не код observer API) без подготовки `reviewContext`, без запуска
reviewer'а plugin'ом и без ack события.

**REV-013.** Review worktree MUST быть отдельным от основного checkout
пользователя; его создаёт coordinator. Reviewer **MUST NOT** менять основной
checkout и **MUST NOT** выполнять push. Запуск reviewer'а в основном checkout
или в произвольном каталоге, не возвращённом coordinator'ом, запрещён.

## 10. Состояния и recovery

### 10.1. Delivery

```text
pending ──GET deliveries──> delivered ──ack──> acked
   │                           │
   └───────────┬───────────────┘
               └── access revoked/subscription removed ──> expired
```

**REC-001.** `acked` — терминальное состояние. `expired` — состояние потери
доступа; запись сохраняется для audit и не удаляется по TTL.

**REC-002.** Ack **MUST NOT** быть обязательным условием для получения
следующих событий. Ack также **MUST NOT** означать, что review выполнен.

### 10.2. Dispatch claim

**REC-003.** Состояния:

| Состояние | Смысл |
|---|---|
| `unclaimed` | клиентское состояние: active claim отсутствует; сервер строку `unclaimed` не хранит |
| `active` | claim выдан, lease не истёк |
| `released` | plugin освободил claim |
| `completed` | plugin завершил локальную операцию |
| `expired` | lease истёк или claim перехвачен |
| `unknown` | plugin не знает результат запроса; server-состояние не хранит `unknown` |

**REC-004.** `unknown` — клиентское/reconciliation-состояние, а не значение
`observer_dispatch_claims.status`. При `unknown` **plugin** **MUST**:

1. повторить исходный запрос с тем же `request_key`, если он сохранён;
2. иначе прочитать snapshot, `GET /v1/observer/deliveries` и
   `GET /v1/observer/dispatches?event_id=...` и определить собственный
   `active_claim`, включая claim по event без delivery;
3. при отсутствии однозначного ответа **MUST NOT** выполнять auto-retry,
   auto-approve или второй review; дождаться истечения lease и reconcile.
Coordinator в reconciliation observer API **MUST NOT** участвовать.

### 10.3. Сценарии recovery

| Ситуация | Обязательное поведение |
|---|---|
| Рестарт observer | Outbox, `event_cursor`/`delivery_cursor` и `observer_state.read_cursor` в PostgreSQL; продолжить с durable read cursor; snapshot reconciliation; без дублей по `event_key` |
| Рестарт plugin/OpenCode | `snapshot_cursor`, `delivery_cursor` и inbox в durable storage; snapshot при старте; pending/delivered не теряются |
| Потеря `delivery_cursor` | Snapshot + перечитывание unacked deliveries; дедупликация по `event_key`; без ack невидимого |
| Потерян `reviewed_run_id` / рестарт plugin | Plugin повторяет claim/`GET /dispatches?event_id=...`; reviewed run выбирается заново по OBS-012c; `tasks.current_run_id` не используется; coordinator observer API не вызывает |
| Дубликат delivery | UI/plugin дедуплицирует по `event_key`; ack идемпотентен |
| Потерян ack response | Повтор ack с тем же `request_key`; повтор по `acked` возвращает `acked` |
| Потерян claim response | Повтор claim с тем же `request_key`; иначе `GET /dispatches?event_id=...` или reconcile без auto-action |
| Stale claim | Lease истёк → новый claim с новым `claim_token`; старый получает `lease_expired`/`stale_claim_token` |
| TTL claim истёк во время review | Reviewer останавливается; `submitReview` без нового claim запрещён; reconciliation по `task_get`; если `task_review` уже ушёл — replay с тем же key |
| Superseded event | Claim не выдаётся; delivery помечается `superseded_at`; UI не предлагает Start review |
| Закрытая session | Delivery остаётся `pending`/`delivered`; ack не выполняется; follow binding снимается |
| Offline laptop | Deliveries хранятся на observer'е; при reconnect sync; unacked не удаляются |
| Потерян review response | Повтор `task_review` с тем же key/payload; новый review не создаётся |
| Stale head/ref | Проверка перед submit; отказ без auto-merge и без нового review |

**REC-005.** Snapshot reconciliation **MUST** быть обязательной при старте,
reconnect, потере `delivery_cursor` и после длительного offline. Snapshot
является авторитетным для текущего состояния задач, но **MUST NOT** сам
создавать дубликаты событий: reconciliation сравнивает state fingerprint
(EVT-003) и создаёт событие только если такого `event_key` ещё нет. Audit и
snapshot одного fingerprint'а дают один `event_key`; изменение
`tasks.updated_at` без смены fingerprint'а и `source_cursor` не влияют на
уникальность и не создают новое событие.

**REC-006.** Observer и plugin **MUST NOT** использовать фоновый reaper как
условие корректности. Истечение lease/claim проверяется лениво в транзакции
операции, как в TaskMesh (SPEC CLAIM-008).

**REC-007.** Ack не равен review completed. Только TaskMesh `task_review` и
последующее чтение `task_get`/events подтверждают состояние задачи.

**REC-008.** Live-check claim **MUST NOT** блокировать TaskMesh и подтверждает
состояние только на момент одного согласованного чтения. После изменения
TaskMesh claim становится stale, event и delivery помечаются `superseded`
(STORE-018), а окончательная защита остаётся за TaskMesh review. Race-тест
claim с TaskMesh mutation **MUST** допускать `task_not_reviewable` либо выданный
claim с последующим supersede; скрытая сериализация или блокировка TaskMesh
запрещена.

## 11. Безопасность

**OBSSEC-001.** Действует least privilege: observer DB role read-only к
TaskMesh, consumer token только metadata API, reviewer token только
`tasks:read`+`review`, Git identity только fetch.

**OBSSEC-002.** Bearer token observer'а MUST храниться только как hash.
Сравнение MUST быть constant-time. Rotation/revocation выполняются через
`observer_consumers` (`token_hash`, `enabled`, `revoked_at`).

**OBSSEC-003.** Каждый consumer MUST иметь явный project allowlist.
Межпроектное действие запрещено: consumer с доступом к проекту A **MUST NOT**
ack'ать, claim'ить или читать delivery проекта B. Чужой/несуществующий
ресурс возвращает `forbidden` или `not_found` без утечки данных.

**OBSSEC-004.** Observer API MUST использовать TLS. Plain HTTP MUST NOT
приниматься. Caddy terminates TLS; backend listener SHOULD быть доступен
только локально/в приватной сети.

**OBSSEC-005.** Должны действовать:

- rate limit на consumer и/или IP;
- limit размера тела;
- limit размера `task_title`, `project_name` и `reason`;
- проверка UUID/SHA/ref форматов до записи.

**OBSSEC-006.** Observer MUST NOT логировать:

- raw bearer token или его prefix, достаточный для использования;
- prompt, instructions, acceptance criteria;
- полный diff или содержимое artifacts;
- Git credentials и URL с embedded secrets.

**OBSSEC-007.** Structured logs MAY содержать `consumer_id`, `delivery_id`,
`event_id`, `task_id`, `run_id`, `project_id`, HTTP status, latency и
redacted error. `request_key` логируется только как hash.

**OBSSEC-008.** Audit `ack`, `claim`, `heartbeat`, `release`, `complete`
обязателен; поля, исполнитель и хранение — STORE-006.

**OBSSEC-009.** Observer видит metadata всех разрешённых проектов. Эти данные
MUST считаться чувствительными: доступ к observer'у не даёт доступа к
instructions, коду или artifacts, но раскрывает структуру работ и статусы.

**OBSSEC-010.** Secrets **MUST NOT** попадать в observer events, deliveries,
artifacts, Git, task payload, prompt или TUI logs. Если секрет обнаружен в
свободном тексте, он MUST быть redacted до записи/логирования.

**OBSSEC-011.** Reviewer — настроенный OpenCode reviewer subagent с
permission-профилем REV-004 (default deny; allow `read`/`glob`/`grep`/
`external_directory` и read-only Git; deny `edit`, произвольный `shell`,
`execute`, MCP/TaskMesh tools, commit/push, `envsitter_*`). Reviewer является
доверенным локальным агентом: он MAY читать файлы, разрешённые его
permission-профилем, и OS-level credential isolation не требуется. Reviewer
subagent запускает plugin в review worktree, подготовленном coordinator'ом;
coordinator subagent не запускает. Coordinator
владеет reviewer TaskMesh/Git credentials и выполняет `task_review`, но **MUST
NOT** передавать эти credentials reviewer subagent'у явно (в prompt, аргументах
или специально добавленных env vars). Observer token **MUST NOT** попадать в
prompt, task, event или Git; coordinator не получает его и не вызывает observer
API. Результат reviewer — рекомендация; `task_review` выполняется только после
подтверждения человеком.

**OBSSEC-012.** Cross-project mapping MUST проверяться на каждом действии, а
не только при создании subscription.

## 12. Retention и наблюдаемость

**RET-001.** Unacked (`pending`/`delivered`) deliveries **MUST NOT**
удаляться по TTL. Они могут быть `expired` только при потере доступа и
остаются в хранилище для audit.

**RET-002.** Acked deliveries MAY архивироваться по конфигурируемой политике
(например, 90 дней), но событие и snapshot остаются доступными, пока это
требуется для unacked deliveries.

**RET-003.** Observer MUST публиковать метрики:

| Метрика | Смысл |
|---|---|
| `observer_pending_deliveries` | число pending deliveries (по consumer/project) |
| `observer_oldest_pending_age_seconds` | возраст самой старой pending delivery |
| `observer_event_lag_seconds` | отставание observer'а от TaskMesh |
| `observer_claim_conflicts_total` | число `already_claimed` |
| `observer_api_errors_total` | ошибки API по коду |
| `observer_poll_duration_seconds` | длительность poll TaskMesh |

Метрики **MUST** отдаваться только на loopback admin listener/CLI. Consumer API
**MUST NOT** отдавать метрики, даже аутентифицированному consumer'у (R10).

**RET-004.** Логи MUST быть structured и redacted. Readiness **MUST**
проверять доступность БД, наличие схемы observer'а и возможность читать
TaskMesh views. Readiness **MUST** быть доступна только на loopback admin
listener/CLI, не через consumer API. Публичный `/v1/observer/healthz` остаётся
минимальным liveness-ответом без проверки БД и схемы (R10).

**RET-005.** Backup observer'а MUST выполняться вместе с PostgreSQL TaskMesh
одним согласованным снимком. Restore MUST восстанавливать `observer_*`
согласованно; повторный poll после restore **MUST NOT** создавать дубликаты
благодаря `event_key`.

**RET-006.** Архивация **MUST NOT** создавать «дыру» в `delivery_cursor` /
`event_cursor` диапазоне для unacked deliveries. Если событие архивируется,
metadata, необходимая для его delivery, MUST оставаться доступной до
ack/expiry.

**RET-007.** Версии snapshot (`observer_snapshots`/`observer_snapshot_items`)
хранятся до `expires_at` по политике deployment; после истечения версия MAY
удаляться. Cursor истёкшей или удалённой версии **MUST** возвращать
`invalid_request`. Удаление версии snapshot **MUST NOT** затрагивать
`observer_events`, deliveries и idempotency records.

## 13. Развёртывание

**DEP-OBS-001.** Observer поставляется отдельным binary
`taskmesh-observer` и systemd unit `taskmesh-observer.service` на узле контура
TaskMesh. Пример узла — `hermes-orenda`; конкретный узел определяется
deployment.

**DEP-OBS-002.** Конфигурация observer'а MUST храниться в env-файле с правами
`0600`, принадлежащем service user. Секреты MUST NOT попадать в unit file,
command line или репозиторий.

**DEP-OBS-003.** Caddy MUST терминировать HTTPS для observer API. Отдельный
vhost/subdomain предпочтителен; path-based routing допускается, если Caddy
не смешивает observer token с TaskMesh API.

**DEP-OBS-004.** Схема `observer` и её миграции — см. OBS-010. Миграции
observer'а MUST быть отдельными от миграций TaskMesh; используется отдельная
таблица версии схемы observer'а. Схемой владеет `taskmesh_observer_migrator`;
runtime-роль `taskmesh_observer` DDL не имеет и схему не создаёт.

**DEP-OBS-005.** Миграции observer'а MUST применяться отдельной командой или
отдельным шагом deploy, а не автоматически при старте TaskMesh API. Порядок
deploy: roles → TaskMesh views migration → observer migration → service. Роли
создаёт deploy-шаг, не goose (OBS-013a). Grants на observer-таблицы выдаёт
observer-миграция от имени `taskmesh_observer_migrator`; grants на views
идемпотентно выдаёт deploy-шаг после провижининга ролей. TaskMesh views
migration MUST работать и без observer-ролей.

**DEP-OBS-006.** Service MUST поддерживать graceful shutdown: прекратить
приём новых запросов, завершить текущую транзакцию, не оставлять
полузаписанные events/deliveries.

**DEP-OBS-007.** Health checks MUST включать публичный
`/v1/observer/healthz` (liveness, минимальный ответ) и отдельную
readiness-проверку deployment, которая проверяет БД/схему. Readiness и metrics
**MUST** быть доступны только на loopback admin listener/CLI, не через
consumer API (R10). systemd SHOULD
использовать `Restart=always` и ограничения (`ProtectSystem`,
`NoNewPrivileges`, отдельный user).

**DEP-OBS-008.** API версия v1. Ломающие изменения требуют `/v2`; аддитивные
поля допустимы, если клиент игнорирует неизвестные **response**-поля.
Неизвестные **request**-поля по-прежнему отклоняются.

**DEP-OBS-009.** Observer MUST NOT публиковать PostgreSQL наружу. DB
connection — только из приватной сети/локального сокета. Runtime использует
один pool на одной БД, чтобы `SELECT` из views и запись observer outbox шли в
одной транзакции; второй DSN или второе соединение не требуется (OBS-012e).

**DEP-OBS-010.** Plugin MUST устанавливаться как отдельный OpenCode V2
пакет. Observer token задаётся через secret-fd/secret store или env и **MUST
NOT** попадать в prompt, task, event или Git. Reviewer и Git credentials
принадлежат coordinator'у и **MUST NOT** передаваться reviewer subagent'у явно;
отдельный uid/process для reviewer не обязателен. Любое расширение
permission-профиля reviewer требует security review.

### 13.1. Административный интерфейс observer

**DEP-OBS-011.** Для управления consumers, allowlist и subscriptions MUST
существовать административный интерфейс `taskmesh-observer admin` как local
CLI/Unix socket или отдельный admin endpoint вне consumer API. Admin-доступ
MUST использовать отдельную admin-роль (локальный OS-пользователь/Unix socket
или admin secret) и **MUST NOT** приниматься по consumer bearer token.
Consumer token не имеет доступа к административным операциям.

**DEP-OBS-012.** Admin CLI MUST поддерживать:

- `bootstrap` — создать consumer, project allowlist, subscriptions и вывести
  token ровно один раз;
- `rotate-token` — выдать новый token, инвалидировать старый;
- `revoke` — установить `enabled = false` и `revoked_at`, немедленно запретив
  API-доступ;
- `allowlist` — добавить/удалить проект, не выходя за пределы явного
  allowlist;
- `subscription` — включить/выключить привязку consumer к проекту и типы
  событий.

**DEP-OBS-013.** Raw token выводится один раз при bootstrap/rotation и
хранится только как hash (`observer_consumers.token_hash`). Admin-операции
MUST быть доступны только локальному оператору/администратору, а не
consumer-клиенту, и SHOULD аудироваться.

## 14. Acceptance criteria

Ниже — проверяемые критерии приёмки интеграции. Они не заменяют acceptance
criteria TaskMesh из [SPEC.md §30](SPEC.md#30-критерии-приёмки-mvp).

**ACC-OBS-001.** Два проекта, два consumer'а с разными allowlist. Consumer
проекта A видит только события A; попытка ack/claim delivery проекта B даёт
`forbidden`/`not_found`; snapshot не содержит задач B.

**ACC-OBS-002.** OpenCode открыт в `~/aero-admin`, consumer подписан на
`verstak`. Событие `verstak` приходит в inbox; Start review использует
execution directory `/work/projects/verstak`; CWD `~/aero-admin` не влияет на
маршрутизацию.

**ACC-OBS-003.** Закрытие session/TUI/OpenCode не делает ack: delivery
остаётся `pending`/`delivered`; после повторного открытия событие доступно;
новая произвольная session не забирает его автоматически.

**ACC-OBS-004.** Рестарт plugin, рестарт observer и reconnect не теряют
pending deliveries, не создают дубликатов `event_key` и восстанавливают inbox
из durable `snapshot_cursor`/`delivery_cursor`/storage. Один и тот же state
fingerprint (`task_id`, `run_id`, `status`, `head_commit`, `run_task_revision`),
найденный через audit и через snapshot, даёт один `event_key`; изменение
`tasks.updated_at` без смены fingerprint'а и `source_cursor` не создают новое
событие и не влияют на дедупликацию.

**ACC-OBS-005.** Потеря `delivery_cursor`: plugin вызывает snapshot,
перечитывает unacked deliveries, дедуплицирует по `event_key`, не ack'ает
невидимое и восстанавливает корректный inbox.

**ACC-OBS-006.** Первый запуск на большом backlog не порождает toast-спам и
системное attention; старые элементы видны в inbox, но не создают серию
уведомлений и не ack'аются автоматически.

**ACC-OBS-007.** Два consumer'а видят одно `review_ready`; оба пытаются
claim; ровно один получает active claim, второй — `already_claimed`; второй
review-attempt не запускается.

**ACC-OBS-008.** Stale `run_task_revision`, `run_id`, `head_commit` или
`result_ref`: claim выполняет live-сверку с canonical reviewed run (OBS-012c),
отклоняет несовпадение с `stale_revision`, а при `task.status != review` — с
`task_not_reviewable`; stale event/delivery помечается `superseded_at` и не
получает claim. `tasks.current_run_id = NULL` в review не ломает claim:
используется reviewed run, а не current_run_id. Старый `review_ready` после
`changes_requested`/нового Run также даёт `task_not_reviewable` без
auto-action.

**ACC-OBS-009.** Потерян response `task_review`: повтор с тем же
`request_key` и payload возвращает сохранённый результат и не создаёт второй
review; новый key для того же результата не используется.

**ACC-OBS-010.** Reviewer — настроенный OpenCode reviewer subagent, проверяется:

- конфигурация permission-профиля: `edit`, произвольный `shell` (кроме
  allowlisted Git), `execute`, MCP/TaskMesh tools, commit/push и `envsitter_*`
  denied;
- разрешены `read`, `glob`, `grep` и read-only Git (`status`, `diff`, `log`,
  `show`, `ls-files`, `diff-tree`, `rev-parse`, `merge-base`, `cat-file`);
- reviewer subagent порождается plugin'ом в review worktree, который вернул
  coordinator в `reviewContext`; coordinator subagent не запускает;
- `prepareReview` возвращает только `reviewContext`/worktree path, без findings
  и decision; findings приходят plugin'у от reviewer'а и показываются человеку
  **до** подтверждения;
- `submitReview` вызывается только после явного подтверждения человеком и
  приводит к `task_review` у coordinator;
- в prompt и аргументах coordinator'а нет credential values (TaskMesh token,
  observer token, Git credentials);
- reviewer не вызывает `task_review` сам;
- auto-approve отсутствует: findings до подтверждения, `task_review` только
  после подтверждения человеком.

**ACC-OBS-011.** Observer не может мутировать TaskMesh: SQL-тест подтверждает
отсутствие `INSERT`/`UPDATE`/`DELETE` на `tasks`, `task_runs`,
`task_events`, `task_reviews`, `run_git_results`; API observer'а не содержит
endpoint'ов review/requeue/cancel/claim TaskMesh. Негативный тест прав
подтверждает, что direct table `SELECT` запрещён observer role и что через
views невозможно прочитать `tasks.instructions`, `acceptance_criteria`,
`context`, `task_runs.task_snapshot/result` и `run_git_results.checks`.

**ACC-OBS-012.** Read-only Git identity может fetch разрешённый ref, но push
и force-push отклоняются; coordinator не использует worker credentials.

**ACC-OBS-013.** Payload events/deliveries и логи не содержат token,
instructions, prompt, полного diff, artifact content и credentials; проверка
включает негативный тест с маркером-секретом в задаче.

**ACC-OBS-014.** Ack идемпотентен: повтор с тем же `request_key` возвращает
тот же результат; повтор по `acked` delivery не создаёт второй мутации; ack
не меняет TaskMesh и не считается завершённым review.

**ACC-OBS-015.** Claim/heartbeat/release/complete: stale `claim_token` даёт
`stale_claim_token`, истёкший lease — `lease_expired`, чужой claim —
`not_found`; после release другой consumer может claim; после complete claim
не active; TTL соблюдает default 30m/max 2h.

**ACC-OBS-016.** Snapshot reconciliation после потери `delivery_cursor` и
рестарта восстанавливает inbox и текущие actionable задачи; observer
продолжает с durable `observer_state.read_cursor`; повторный poll и snapshot
не создают дубликаты по `event_key`, в том числе при изменении
`tasks.updated_at` без смены fingerprint'а; unacked deliveries сохраняются.

**ACC-OBS-017.** Restart/backup restore: observer tables восстанавливаются
вместе с TaskMesh PostgreSQL; повторный poll не создаёт дубликаты; unacked
deliveries не потеряны.

**ACC-OBS-018.** Нет subscription — нет delivery. Событие сохраняется, но не
уходит «ближайшему» агенту; unknown project mapping даёт клиентское состояние
`unrouted` (не код observer API) и не запускает auto-действие.

**ACC-OBS-019.** `review_ready` создаётся только при фактическом
`task.status=review`; `task.completed` при `review_policy=none` не создаёт
`review_ready`; `done` по умолчанию не доставляется. Один и тот же state
fingerprint через audit и snapshot даёт один `event_key`; `tasks.updated_at` и
`source_cursor` не входят в `event_key` и не создают новое событие.

**ACC-OBS-020.** `review_ready → changes_requested → новый Run`: старый
`review_ready` помечается superseded и не переиспользуется для нового head;
новый Run даёт новый `run_id`/`run_task_revision`, поэтому меняется state
fingerprint и новый `review_ready` имеет новый `event_key` (а не из-за
`tasks.updated_at`; повторный возврат к тому же fingerprint'у нового события
не создаёт, EVT-004); claim старого результата
отклоняется с `stale_revision`/`task_not_reviewable`; live-сверка
`task.status = review` и canonical reviewed run (OBS-012c) обязательна;
`tasks.current_run_id` не используется. Rework проверяет, что
`run_task_revision` описывает результат Run, а `task_review.task_revision`
берётся из актуального `task_get.revision` (`current_task_revision`) и MAY
отличаться от `run_task_revision`.

**ACC-OBS-021.** Caddy/HTTPS: plain HTTP к observer API отклоняется; токен
одного consumer'а не даёт доступа к deliveries другого; revocation токена
немедленно запрещает API-доступ.

**ACC-OBS-022.** `GET /v1/observer/tasks` и `GET /v1/observer/deliveries`
соблюдают JSON-схему, отклоняют неизвестные поля/параметры, ограничивают
`limit` и не возвращают чужие проекты/consumer'ов; используются
`snapshot_cursor` и `delivery_cursor` раздельно.

**ACC-OBS-023.** `taskmesh-observer admin` bootstrap создаёт consumer,
allowlist и subscription, выводит token ровно один раз; rotate инвалидирует
старый token; revoke немедленно запрещает API-доступ; consumer token не имеет
доступа к admin-операциям.

**ACC-OBS-024.** Claim по `event_id` без delivery создаёт claim с nullable
`delivery_id`; после потери response он читается через
`GET /v1/observer/dispatches?event_id=...` и не требует второго claim.

**ACC-OBS-025.** `event_cursor`, `delivery_cursor` и `snapshot_cursor`
различаются: deliveries пагинируются по `delivery_cursor`, tasks — по
`snapshot_cursor`; client не может подменить один cursor другим.

**ACC-OBS-026.** Review pipeline разделён на два local RPC:

- plugin делает observer claim, затем `prepareReview` → coordinator возвращает
  `reviewContext` и worktree path без findings/decision;
- reviewer subagent порождает plugin в этом worktree; coordinator его не
  запускает; reviewer возвращает findings и не вызывает `task_review`;
- findings показываются человеку до подтверждения; auto-approve отсутствует;
- только после подтверждения plugin вызывает `submitReview`, и coordinator
  выполняет `task_review` с `current_task_revision` из свежего `task_get`;
- coordinator не вызывает observer API; `complete`/ack выполняет plugin только
  после подтверждённого `task_review`.

**ACC-OBS-027.** Событие без Run: `failed`/`blocked`/`cancelled`/`done` без
связанного Run создаёт событие с `run_id = null` и `run_task_revision = null`,
Git metadata null; audit и snapshot одного состояния дают одинаковый `run_id`
и `event_key`; `cancelled` с audit-записью без run даёт null
`run_id`/revision/Git; `cancelled` без Run не заимствует прежний `succeeded`
Run; supersede non-review события сверяет `status` и provenance по EVT-001b,
а не ищет succeeded run; `task.failed` с `resulting_status = 'ready'`
(retryable) не даёт provenance для failed-события, а `task.failed` без
`status` даёт fallback `resulting_status = 'failed'` (attempts_exhausted) и
корректный `run_id`/`event_key`; `task.reviewed` с разными `resulting_status`
(review vs approve) даёт разный provenance; разные
`run_id`/`head_commit`/`run_task_revision` дают
разные `event_key` и `result_key`, а `updated_at`/`source_cursor`/`attempt`
ключ не меняют; `event_id` детерминирован из `event_key` (EVT-003a).

**ACC-OBS-028.** Версионированный snapshot: первая страница `GET /tasks`
создаёт `snapshot_version` для consumer'а в `REPEATABLE READ`; следующие
страницы читают ту же версию только под consumer'ом-владельцем и не
пересчитывают задачи; cursor содержит `snapshot_version`, `(updated_at,
task_id)` и filter binding; неизвестный, истёкший или чужой filter binding
cursor даёт `invalid_request`; страницы разных версий не смешиваются; второй
consumer не может прочитать версию первого, даже при совпадении `filter_key`
(cursor чужого consumer'а — `invalid_request`).

**ACC-OBS-029.** Журнал мутаций delivery: создание, ack, supersede и `expired`
добавляют строку в `observer_delivery_mutations` и назначают новый монотонный
`delivery_cursor`; read receipt `pending → delivered` строку не добавляет и
cursor не меняет. `delivery_id` и `event_key` стабильны;
`next_delivery_cursor = null` означает конец выборки, не сбрасывает durable
cursor клиента; `after` работает как нижняя граница `mutation_seq`, повторный
GET отдаёт только последнее состояние каждого delivery; синтаксически валидный
cursor с несуществующим `seq` — валидная граница и пустой результат,
`invalid_request` только для malformed/чужого типа/отрицательного seq.
100 pending deliveries при `limit=50`: две страницы возвращают все 100 без
пропусков, в том числе после перехода в `delivered`; повторная выдача
допустима только как at-least-once, а не как пропуск. Superseded delivery не
actionable, но MAY быть acked для очистки inbox.

**ACC-OBS-030.** Subscriptions не ретроактивны: новая или повторно включённая
subscription не получает старый backlog; `expired` deliveries не воскресают;
backfill отсутствует; snapshot остаётся доступен по allowlist, а claim по
`event_id` без delivery — только consumer'у с enabled subscription на project
события (иначе `forbidden`).

**ACC-OBS-031.** DB-роли и порядок: `taskmesh_observer_migrator` владеет схемой
`observer` и применяет миграции; `taskmesh_observer` имеет `SELECT` только на
пять views и DML только на observer-таблицы, без DDL и direct table access к
TaskMesh; роли создаёт deploy-шаг, не goose; порядок roles → TaskMesh views
migration → observer migration → service соблюдён; runtime читает views и
пишет outbox в одной транзакции одного pool; grants на observer-таблицы выдаёт
observer-миграция от migrator; TaskMesh views migration проходит на БД без
observer-ролей (условные GRANT через `pg_roles`/`DO`), не требует observer для
обычного deploy и не падает; повторный deploy после провижининга ролей
идемпотентно выдаёт grants на views.

## 15. Non-goals и будущее

**FUT-001.** Состав non-goals MVP (Jev, auto-dispatch, auto-approve,
auto-merge, Web UI, GUI plugin, Kafka/Redis/NATS, отдельный notification
broker, per-project watcher-токены) зафиксирован в OBS-007. FUT-001 не
добавляет исключений и не разрешает эти компоненты скрытно.

**FUT-002.** Будущий auto-dispatch MAY быть добавлен только при наличии:

- exclusive dispatch claim с lease и TTL;
- монотонный `claim_token` на уровне результата и проверки stale token;
- reconciliation по `task_get`/`run_id`/`head_commit`;
- явной политики, не нарушающей один active Run и review/rework TaskMesh.

**FUT-003.** Будущий bundle transport MAY быть добавлен как альтернативный
канал доставки metadata/артефактов, но не заменяет Git handoff и не
обходит SHA/ancestry проверки.

**FUT-004.** Этот документ **MUST NOT** менять смысл [SPEC.md](SPEC.md).
Интеграция принята как опциональная (v0.5, Accepted); ссылки добавлены в
SPEC §31, README и [DECISIONS.md](DECISIONS.md) (D19). Принятие **MUST NOT**
добавлять observer в обязательные профили TaskMesh.

**FUT-005.** Будущие hooks/API OpenCode V2, отличающиеся от описанных здесь,
MUST проверяться по актуальной документации OpenCode и не должны менять
нормативные гарантии этого документа без новой версии OBS-SPEC.

**FUT-006.** Следующие пункты ревизии v0.4 осознанно отложены и не являются
открытыми MUST:

- имена и сигнатуры OpenCode V2 plugin SDK проверяются при реализации (FUT-005);
- retention `acked` deliveries и `observer_audit` (например, 90 дней)
  утверждается при deployment в пределах RET-002;
- bundle fallback (FUT-003) MAY отсутствовать; без него coordinator обязан
  явно отказать в review без remote-доступа;
- способ хранения reviewer/Git credentials в coordinator'е (secret store, SSH
  agent с ограничением) выбирается при реализации; расширение
  permission-профиля reviewer требует security review (§9).

## 16. Закрытые вопросы ревизии v0.5

§16 ревизии v0.4 закрыт. Каждый открытый вопрос получил реализацию:

1. Canonical-формат `event_key`/`result_key`, canonical empty, sorting,
   encoding, UUID namespace и test vectors — в
   [OBSERVER_IMPLEMENTATION_NOTES.md](OBSERVER_IMPLEMENTATION_NOTES.md) (R3).
2. Имена и сигнатуры OpenCode V2 plugin SDK — отложены в FUT-006 и
   проверяются при реализации plugin'а.
3. Retention `acked` deliveries и `observer_audit` — отложен в FUT-006;
   действует в пределах RET-002.
4. Bundle fallback — отложен в FUT-006 и FUT-003; coordinator обязан явно
   отказать без remote-доступа.
5. Reviewer/Git credentials в coordinator'е — отложено в FUT-006;
   permission-профиль reviewer зафиксирован в REV-004 и OBSSEC-011.

Открытых вопросов, блокирующих принятие OBS-SPEC-001, не осталось. plugin, TUI
и review coordinator остаются вне scope central observer; полная приёмка
OBS-SPEC-001 без них не закрывается (см. ACC-OBS-002/006/009/010/012/026).
Plugin/UI-части ACC-OBS-003, ACC-OBS-005 и ACC-OBS-006 применимы только
частично: серверная часть проверяется observer'ом, TUI/follow binding — нет.
