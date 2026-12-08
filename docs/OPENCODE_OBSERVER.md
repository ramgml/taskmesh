# TaskMesh observer и интеграция с OpenCode V2

- **ID:** OBS-SPEC-001
- **Статус:** Draft integration spec v0.1
- **Дата:** 2026-12-08
- **Нормативная база:** [SPEC.md](SPEC.md), [DECISIONS.md](DECISIONS.md), [AGENT_PROTOCOL.md](AGENT_PROTOCOL.md)
- **Область:** опциональная интеграция; не является частью baseline TaskMesh.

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
Их API, таблицы, имена RPC-методов и конфигурационные ключи, описанные ниже,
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
| Git handoff использует reviewer credentials | Reviewer credential не передаётся worker'у и reviewer LLM |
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
| **Review coordinator** | Локальный компонент OpenCode-интеграции, который координирует claim, fetch, review и `task_review`; работает с отдельными credentials |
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
taskmesh-observer (systemd, hermes-orenda)
  ├─ poll TaskMesh tables/views
  ├─ observer_* outbox tables
  └─ HTTPS API v1 + bearer
        │
        │ HTTPS (metadata only)
        ▼
OpenCode V2 server plugin
  ├─ durable cursor/inbox (ctx.storage)
  ├─ RPC: snapshot/sync/ack/snooze/claimReview/release
  └─ TUI: inbox, counters, /taskmesh
        │
        ├── review coordinator (local, separate credentials)
        │      ├─ TaskMesh reviewer identity (tasks:read, review)
        │      ├─ Git read-only identity
        │      └─ clean review worktree
        │
        └── reviewer LLM
               └─ только fetched commit/diff/metadata и acceptance criteria
                  (без TaskMesh/Git credentials)
        │
        └── task_review (через TaskMesh MCP/REST, reviewer identity)
```

**OBS-009.** Observer **MUST** разворачиваться на `hermes-orenda` рядом с API
TaskMesh как отдельный systemd service `taskmesh-observer.service`. Он **MUST
NOT** быть частью процесса `taskmesh-server`.

**OBS-010.** Observer **MUST** иметь собственную схему `observer` (или
эквивалентный выделенный namespace) для outbox-таблиц. Схема TaskMesh **MUST
NOT** использоваться для записи observer'ом.

**OBS-011.** Plugin **MUST** быть отдельным пакетом OpenCode V2 (server + RPC +
TUI) и **MUST NOT** входить в core TaskMesh, `taskmesh-mcp` или
`taskmesh-server`.

### 3.2. Права PostgreSQL

**OBS-012.** Роль PostgreSQL observer'а (`taskmesh_observer`) MUST иметь:

- `SELECT` на таблицы или стабильные read-only views TaskMesh, необходимые для
  событий: `projects`, `tasks`, `task_runs`, `run_git_results`, а также
  metadata-колонки `task_events` (cursor, task_id, run_id, тип, timestamp);
  payload events читать не требуется;
- `USAGE` на схему TaskMesh;
- `INSERT`/`UPDATE` только на собственные таблицы `observer_*`;
- `USAGE`/`CREATE` в выделенной схеме observer'а в объёме, необходимом
  миграциям observer'а.

**OBS-013.** Роль observer'а MUST NOT иметь `INSERT`, `UPDATE`, `DELETE` или
`TRUNCATE` на таблицы TaskMesh и MUST NOT иметь права менять ownership, locks,
events, reviews или idempotency records TaskMesh.

**OBS-014.** Предпочтительно читать TaskMesh через стабильные read-only views,
созданные отдельной миграцией TaskMesh. Имена views и точный набор колонок —
деталь реализации; они MUST быть неизменяемым read contract для observer'а.

**OBS-015.** Отсутствие права записи в TaskMesh MUST проверяться тестом прав
(см. ACC-OBS-011), а не только конфигурацией.

### 3.3. Observer API и аутентификация

**OBS-016.** Observer API MUST работать только по HTTPS и принимать bearer
token в заголовке `Authorization`.

**OBS-017.** Bearer token observer'а MUST мапиться на `consumer_id` и
project allowlist. `consumer_id` **MUST** браться только из токена и **MUST
NOT** приниматься из query, body или заголовка, задаваемого клиентом.

**OBS-018.** Токен observer'а даёт доступ только к metadata API observer'а и
MUST NOT приниматься API TaskMesh, MCP, Git remote или review action.

### 3.4. Границы реализации

| Компонент | Язык / форма | Владеет | MUST NOT |
|---|---|---|---|
| `taskmesh-observer` | отдельный Go binary, systemd | чтением TaskMesh, `observer_*`, HTTP API v1 | писать в TaskMesh, выполнять review/claim/cancel |
| OpenCode plugin | отдельный TypeScript-пакет OpenCode V2 | polling, cursor, RPC, TUI inbox | содержать TaskMesh core, хранить reviewer/Git credentials в конфиге plugin |
| Review coordinator | локальный компонент/команда интеграции | claim, fetch, запуск reviewer, `task_review` | передавать свои credentials reviewer LLM |
| Reviewer LLM | модель внутри OpenCode | анализ уже полученных данных | иметь TaskMesh/Git credentials |

## 4. Нормализованное событие

### 4.1. Обязательные поля

**EVT-001.** Нормализованное событие MUST содержать как минимум:

| Поле | Тип | Обязательность | Смысл |
|---|---|---|---|
| `event_id` | UUID | да | Стабильный ID события observer'а |
| `cursor` | opaque string | да | Монотонный непрозрачный курсор observer'а |
| `event_key` | string | да | Ключ дедупликации (см. EVT-003) |
| `event_type` | enum | да | `review_ready`, `failed`, `blocked`, `cancelled`; `done` — опционально |
| `project_id` | UUID | да | Проект TaskMesh |
| `project_name` | string | да | Отображаемое имя проекта |
| `task_id` | UUID | да | Задача |
| `task_title` | string | да | Заголовок задачи (метаданные) |
| `status` | enum | да | Фактический статус TaskMesh на момент формирования: `review`, `failed`, `blocked`, `cancelled`, `done` |
| `task_revision` | integer | да | Revision задачи, к которой относится событие |
| `run_id` | UUID или null | да | Run, к которому относится событие, если применимо |
| `base_commit` | string или null | да | Полный Git SHA базового commit, если задача Git-capable |
| `head_commit` | string или null | да | Полный Git SHA результата, если известен |
| `result_ref` | string или null | да | Server-issued result ref, если известна |
| `created_at` | RFC 3339 | да | Время создания события observer'ом |
| `updated_at` | RFC 3339 | да | `updated_at` задачи TaskMesh, на основании которого построено событие |

**EVT-002.** `event_type` и `status` связаны, но не взаимозаменяемы:

- `review_ready` **MUST** соответствовать фактическому `task.status = review`;
- `failed` — `task.status = failed`;
- `blocked` — `task.status = blocked`;
- `cancelled` — `task.status = cancelled`;
- `done` — `task.status = done` и только при явно включённой опции
  (по умолчанию выключено).

**EVT-003.** `event_key` MUST быть стабильной строкой, построенной как минимум
из:

```text
task_id + run_id + task_revision + status + head_commit
```

где отсутствующие значения кодируются канонически (например, пустой строкой),
а `head_commit` — полным SHA без сокращений. Эквивалентная стабильная форма
допускается только если она сохраняет те же свойства уникальности и
дедупликации. `event_key` MUST быть уникальным в observer'е.

**EVT-004.** Повторный poll, рестарт observer'а, повторная доставка или
повторный snapshot **MUST NOT** создавать второе событие с тем же
`event_key`.

**EVT-005.** `cursor` MUST быть непрозрачным для клиента и монотонно
возрастающим в пределах observer'а. Клиент **MUST NOT** интерпретировать
`cursor` как timestamp или как `event_id`.

**EVT-006.** `review_ready` **MUST** строиться из авторитетного снимка
`tasks`/`task_runs`/`run_git_results`, а не из одного сырого события
`task.completed`. `task.completed` при `review_policy = none` ведёт к `done`,
а не к `review_ready`. Событие `review_ready` для устаревшего Run или
неактуального `task_revision` **MUST NOT** создаваться.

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
  "event_id": "8d4f0f8e-7c1a-4b6d-9e7f-2f9d0c1a6b31",
  "cursor": "obs_01J8Z9K3T4",
  "event_key": "tsk_123|run_456|7|review|abcdef0123456789abcdef0123456789abcdef01",
  "event_type": "review_ready",
  "project_id": "prj_alpha",
  "project_name": "alpha",
  "task_id": "tsk_123",
  "task_title": "Добавить health-check endpoint",
  "status": "review",
  "task_revision": 7,
  "run_id": "run_456",
  "base_commit": "0123456789abcdef0123456789abcdef01234567",
  "head_commit": "abcdef0123456789abcdef0123456789abcdef01",
  "result_ref": "refs/heads/taskmesh/tsk_123/run_456",
  "created_at": "2026-12-08T10:15:30Z",
  "updated_at": "2026-12-08T10:15:28Z"
}
```

### 4.3. Источник и формирование

**EVT-011.** Observer SHOULD использовать audit events TaskMesh как durable
триггер, но MUST проверять фактический снимок задачи перед созданием
actionable события. Если audit event и снимок расходятся, приоритет имеет
снимок TaskMesh.

**EVT-012.** Формирование события и вставка в outbox MUST быть
транзакционными в PostgreSQL observer'а. Событие **MUST NOT** считаться
созданным, пока не зафиксированы и событие, и его deliveries.

**EVT-013.** Observer MUST хранить собственный durable read cursor по
TaskMesh audit events (или эквивалентный механизм), чтобы после рестарта
продолжать с минимальным окном повторного чтения. Потеря этого cursor **MUST**
восстанавливаться snapshot reconciliation (см. §10).

## 5. Хранилище observer

### 5.1. Таблицы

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

**STORE-003.** `observer_events`:

| Колонка | Смысл |
|---|---|
| `event_id` | PK |
| `cursor` | уникальный монотонный opaque cursor |
| `event_key` | UNIQUE |
| `event_type` | enum |
| `project_id`, `project_name` | проект |
| `task_id`, `task_title` | задача |
| `status`, `task_revision` | состояние |
| `run_id`, `base_commit`, `head_commit`, `result_ref` | Run/Git metadata, nullable |
| `payload` | JSONB только с полями EVT-001 |
| `created_at`, `updated_at` | timestamps |

**STORE-004.** `observer_deliveries`:

| Колонка | Смысл |
|---|---|
| `delivery_id` | PK |
| `event_id` | FK на `observer_events` |
| `consumer_id` | FK на `observer_consumers` |
| `status` | `pending`, `delivered`, `acked`, `expired` |
| `created_at` | время создания |
| `delivered_at` | nullable |
| `acked_at` | nullable |
| `expired_at` | nullable |
| `archived_at` | nullable; архив acked-записей |

Ограничения: UNIQUE `(event_id, consumer_id)`; индекс по
`(consumer_id, status, created_at)`.

**STORE-005.** `observer_dispatch_claims`:

| Колонка | Смысл |
|---|---|
| `claim_id` | PK |
| `delivery_id` | FK на delivery, nullable при claim по event |
| `event_id` | FK на событие |
| `consumer_id` | владелец claim |
| `task_id`, `run_id`, `task_revision`, `head_commit` | ожидаемый результат |
| `status` | `active`, `released`, `completed`, `expired` |
| `lease_expires_at` | серверное время |
| `fencing_token` | монотонный token observer'а, отдельный от TaskMesh fencing |
| `created_at`, `updated_at`, `released_at`, `completed_at` | timestamps |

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

**STORE-009.** `cursor` является opaque и монотонным. Observer **MUST NOT**
переиспользовать cursor после рестарта или архивации.

**STORE-010.** `pending` и `delivered` deliveries **MUST NOT** удаляться по
TTL. Они могут быть помечены `expired` только при потере доступа consumer'а
(revoke/disable/subscription removal) и остаются доступными для audit.

**STORE-011.** `acked` deliveries MAY архивироваться по конфигурируемой
политике. Архивирование **MUST NOT** удалять событие, пока на него есть
неархивированная delivery.

**STORE-012.** Для одного event/result **MUST** существовать не более одного
active dispatch claim. Ограничение обеспечивается partial unique index,
например по `event_id`, где `status = 'active'`, либо эквивалентным
ограничением по `(task_id, run_id, task_revision, head_commit)`.

**STORE-013.** `fencing_token` в `observer_dispatch_claims` — это **отдельный**
token observer'а. Он **MUST NOT** совпадать по смыслу с fencing token Run в
TaskMesh и **MUST NOT** использоваться для мутаций TaskMesh.

**STORE-014.** Переход claim в `expired` **MUST** вычисляться лениво при
новом claim/heartbeat/complete (по серверному времени) и **MUST NOT** требовать
фонового reaper'а для корректности.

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
`invalid_request`.

**API-004.** Все mutating endpoints **MUST** требовать непустой `request_key`.
`request_key` уникален в scope `consumer_id + operation + key`; сервер хранит
canonical fingerprint и сохранённый response. Повтор с тем же fingerprint
возвращает сохранённый response. Тот же key с другим payload или target
resource **MUST** возвращать `idempotency_conflict`.

**API-005.** Ошибка имеет форму:

```json
{
  "code": "stale_revision",
  "message": "human-readable message",
  "details": {"task_revision": {"expected": 7, "actual": 8}}
}
```

**API-006.** Полный набор доменных error codes:

```text
invalid_request
forbidden
not_found
idempotency_conflict
stale_revision
already_claimed
lease_expired
stale_fencing_token
task_not_reviewable
```

Других доменных кодов в v1 нет. HTTP 429 и 5xx MAY использовать
transport-level `rate_limited` и `internal_error`; они не являются исходом
domain-операции и считаются retryable с backoff.

**API-007.** HTTP status mapping:

| Код | HTTP |
|---|---|
| `invalid_request` | 400 |
| `forbidden` | 403 |
| `not_found` | 404 |
| `idempotency_conflict` | 409 |
| `stale_revision` | 409 |
| `already_claimed` | 409 |
| `lease_expired` | 409 |
| `stale_fencing_token` | 409 |
| `task_not_reviewable` | 409 |

**API-008.** Лимит размера тела — 64 KiB по умолчанию (конфигурируемо, но не
более 256 KiB). `limit` для списков — 1…200, по умолчанию 50. Превышение
лимита тела или `limit` — `invalid_request`.

**API-009.** Все endpoint'ы, возвращающие список, используют opaque cursor
пагинации и возвращают `next_cursor` (nullable). Клиент **MUST NOT**
конструировать cursor самостоятельно.

**API-010.** API **MUST NOT** поддерживать long-poll. Plugin опрашивает
endpoint'ы с интервалом из §8.

### 6.2. Endpoint'ы

#### `GET /v1/observer/healthz`

**API-011.** Endpoint MUST требовать bearer authentication так же, как
остальные endpoint'ы, и возвращать liveness/readiness observer'а без раскрытия
секретов:

```json
{"status": "ok", "api_version": "v1", "schema_version": 1}
```

#### `GET /v1/observer/tasks`

**API-012.** Snapshot текущих задач, доступных consumer'у:

```text
GET /v1/observer/tasks?status=review,failed&project_id=<uuid>&limit=50&cursor=<opaque>
```

- `status` — optional, comma-separated; допустимы `review`, `failed`,
  `blocked`, `cancelled`, `done`;
- `project_id` — optional; если передан проект вне allowlist, вернуть
  `forbidden`;
- без `project_id` возвращаются только проекты из allowlist;
- ответ содержит metadata-поля EVT-001 без `cursor`/`event_key`, которые
  относятся к событиям; для snapshot используется `task_revision`,
  `updated_at` и текущий Run;
- `next_cursor` — nullable.

**API-013.** Snapshot **MUST** быть согласованным на момент запроса и **MUST
NOT** содержать задачи проектов вне allowlist.

#### `GET /v1/observer/deliveries`

**API-014.** Возвращает deliveries аутентифицированного consumer'а:

```text
GET /v1/observer/deliveries?after=<cursor>&limit=50
```

- `after` — optional opaque cursor; если не передан, сервер MAY вернуть
  самый старый доступный `pending`/`delivered` элемент в пределах лимита;
- ответ: `{"deliveries": [...], "next_cursor": "..."}`;
- каждая delivery содержит `delivery_id`, `status`, `created_at`,
  `delivered_at`, `acked_at`, вложенное событие EVT-001 и optional
  `active_claim` с `claim_id`, `status`, `lease_expires_at` и
  `fencing_token` для собственного claim этого consumer'а;
- `pending` delivery при выдаче **MUST** транзакционно переходить в
  `delivered` и получать `delivered_at`; повторная выдача возвращает
  `delivered` и не создаёт новую delivery;
- deliveries других consumer'ов **MUST NOT** возвращаться.

**API-015.** `after` не должен позволять читать чужие deliveries. Cursor
привязан к consumer'у или проверяется вместе с `consumer_id`; чужой/испорченный
cursor — `invalid_request`.

#### `POST /v1/observer/deliveries/{id}/ack`

**API-016.** Тело:

```json
{"request_key": "ack-2026-12-08-0001"}
```

**API-017.** Ack:

- доступен только владельцу delivery; чужая delivery — `forbidden`;
- `pending`/`delivered` → `acked`;
- повтор с тем же `request_key`/payload возвращает сохранённый ответ;
- повтор по уже `acked` delivery возвращает 200/`acked`;
- `expired` delivery — `invalid_request` с `details.reason = "expired"`;
- ack **MUST NOT** означать завершение review и **MUST NOT** менять TaskMesh.

#### `POST /v1/observer/dispatches/claim`

**API-018.** Тело:

```json
{
  "request_key": "claim-2026-12-08-0001",
  "delivery_id": "dlv_...",
  "expected": {
    "task_revision": 7,
    "run_id": "run_...",
    "head_commit": "abcdef0123456789abcdef0123456789abcdef01",
    "result_ref": "refs/heads/taskmesh/..."
  }
}
```

Допускается `event_id` вместо `delivery_id`; ровно одно из полей обязательно.

**API-019.** Claim MUST:

1. аутентифицировать consumer и проверить allowlist проекта события;
2. проверить, что событие имеет `event_type = review_ready` и
   `status = review`, иначе `task_not_reviewable`;
3. сверить `expected.task_revision`, `run_id`, `head_commit`, `result_ref` с
   событием; расхождение — `stale_revision` с указанием поля в `details`;
4. атомарно закрыть истёкший active claim как `expired` и увеличить
   `fencing_token`;
5. при существующем active claim вернуть `already_claimed`;
6. создать active claim и вернуть его.

**API-020.** Успешный ответ:

```json
{
  "claim_id": "clm_...",
  "delivery_id": "dlv_...",
  "event_id": "...",
  "consumer_id": "...",
  "status": "active",
  "lease_expires_at": "2026-12-08T10:20:00Z",
  "fencing_token": 3,
  "task_id": "...",
  "run_id": "...",
  "task_revision": 7,
  "head_commit": "abcdef0123456789abcdef0123456789abcdef01"
}
```

**API-021.** Dispatch claim **MUST NOT** давать прав на TaskMesh review.
Он координирует только локальные review-attempts; окончательная проверка
state выполняется в TaskMesh через `task_get`/`task_review`.

**API-022.** Если claim-ответ потерян, повтор с тем же `request_key` и
payload **MUST** вернуть сохранённый claim. Повтор с тем же key и другим
payload — `idempotency_conflict`.

#### `POST /v1/observer/dispatches/{id}/heartbeat`

**API-023.** Тело:

```json
{"request_key": "hb-...", "fencing_token": 3}
```

**API-024.** Heartbeat продлевает lease active claim.

- успешный heartbeat возвращает `lease_expires_at`;
- claim не найден или не принадлежит consumer'у — `not_found`;
- истёкший lease **MUST NOT** восстанавливаться heartbeat'ом: claim
  закрывается лениво, ответ — `lease_expired`;
- `fencing_token` не совпадает с текущим — `stale_fencing_token`;
- heartbeat **MUST NOT** менять TaskMesh lease или Run.

#### `POST /v1/observer/dispatches/{id}/release`

**API-025.** Тело:

```json
{"request_key": "rel-...", "fencing_token": 3, "reason": "cancelled by user"}
```

**API-026.** Release переводит active claim в `released`, освобождает
эксклюзивность и **MUST NOT** менять TaskMesh. Повтор с тем же
`request_key` идемпотентен. После release другой consumer MAY claim тот же
результат, если событие всё ещё актуально. `reason` — свободный текст без
секретов.

#### `POST /v1/observer/dispatches/{id}/complete`

**API-027.** Тело:

```json
{"request_key": "cmp-...", "fencing_token": 3, "note": "review submitted"}
```

**API-028.** Complete переводит active claim в `completed` и является
bookkeeping observer'а. Complete:

- **MUST NOT** означать, что `task_review` успешно выполнен;
- **MUST NOT** менять TaskMesh;
- **MUST NOT** автоматически ack'ать delivery;
- идемпотентен по `request_key`; при уже `completed` возвращает текущее
  состояние.

**API-029.** Любая mutating операция с claim проверяет `consumer_id`,
`claim_id` и `fencing_token`. Чужой claim — `not_found` (без раскрытия
существования), истёкший — `lease_expired`, устаревший token —
`stale_fencing_token`.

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
subscription, нет локального mapping для действия) MUST приводить к состоянию
`unrouted`: уведомление не создаёт delivery, действие не выполняется
автоматически. Оператор должен явно создать mapping/subscription.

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

**PLUG-001.** Plugin **MUST** быть отдельным пакетом OpenCode V2 и **MUST
NOT** требовать изменений core TaskMesh или `taskmesh-mcp`.

**PLUG-002.** Plugin **MUST** состоять из server part, RPC-слоя и TUI. Имена
пакетов и регистрация проверяются по актуальной документации OpenCode V2 при
реализации.

**PLUG-003.** Observer token **MUST** передаваться только через environment
или secret store. Он **MUST NOT** храниться в `opencode.jsonc`, в prompt, в
Git, в задаче или в логах.

**PLUG-004.** Plugin **MUST NOT** хранить reviewer TaskMesh token или Git
credentials в конфигурации plugin'а. Эти credentials принадлежат review
coordinator'у (§9).

### 8.2. Server part

**PLUG-005.** Server part MUST опрашивать observer с интервалом по умолчанию
15–30 секунд (рекомендуется 20), конфигурируемо в диапазоне 5–60 секунд.

**PLUG-006.** Server part MUST хранить durable cursor и inbox в
`ctx.storage` (или эквивалентном durable storage, предоставляемом OpenCode V2
plugin context). In-memory хранение **MUST NOT** быть единственным.

**PLUG-007.** При старте, reconnect и потере cursor server part MUST:

1. вызвать snapshot observer'а;
2. продолжить sync с последнего durable cursor;
3. при отсутствии/невалидности cursor перечитать доступные unacked
   deliveries и дедуплицировать по `event_key`;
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

**PLUG-010.** Server part **MUST NOT** вызывать `task_review`, `task_claim`,
`task_requeue` или `task_cancel` observer-токеном.

### 8.3. RPC

**PLUG-011.** Plugin MUST предоставлять RPC-методы (новый контракт интеграции):

| Метод | Назначение |
|---|---|
| `snapshot` | Полный снимок inbox/текущих actionable задач |
| `sync` | Инкрементальная синхронизация по cursor |
| `ack` | Подтверждение delivery |
| `snooze` | Локальное скрытие элемента на заданное время без ack |
| `claimReview` | Запрос dispatch claim через observer |
| `release` | Освобождение dispatch claim |

**PLUG-012.** Plugin MUST эмитить RPC-события `attention`, `synced` и
`offline` (новый контракт интеграции). RPC events являются **live-only**:
TUI **MUST** вызывать `snapshot` при старте и после reconnect, а не полагаться
на получение прошлых событий.

**PLUG-013.** Reconnect **MUST NOT** терять `pending`/`delivered` deliveries.
`offline` означает потерю связи, но не сбрасывает cursor и не делает ack.

### 8.4. TUI

**PLUG-014.** TUI MUST показывать inbox с разделами:

- **Needs review** — `review_ready`;
- **Failed** — `failed`;
- **Blocked** — `blocked`.

Допускается счётчик непрочитанных и общий счётчик actionable элементов.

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
переводить plugin в `offline`, сохранять cursor/inbox и не выполнять
автоматические действия.

## 9. Review coordinator и credentials

### 9.1. Разделение identities

**REV-001.** Должны существовать разные identities с разными правами:

| Identity | Credential | Права | MUST NOT |
|---|---|---|---|
| Observer consumer | observer bearer token | читать metadata observer'а, ack/claim/release/complete своих deliveries | читать TaskMesh, Git, выполнять review |
| Reviewer TaskMesh | TaskMesh token | `tasks:read`, `review` | create, execute/claim, administration, requeue, cancel |
| Git reviewer | read-only SSH user/git-shell или read-only HTTPS credential | fetch разрешённых source/result remotes | push, force-push, менять remote |
| Reviewer LLM | нет TaskMesh/Git credential | анализировать переданные commit/diff/metadata | вызывать TaskMesh, Git, observer API |

**REV-002.** Observer token MUST NOT давать Git-доступ или право review.
Reviewer TaskMesh token MUST NOT быть доступен observer'у, plugin config,
reviewer LLM или Git helper'у.

**REV-003.** Git identity MUST быть read-only. Для SSH SHOULD использоваться
отдельный пользователь и `git-shell`/forced command, разрешающий только
`git-upload-pack` (fetch) для allowlisted repositories.

**REV-004.** Reviewer LLM MUST NOT получать TaskMesh token, observer token,
Git credentials, SSH agent, cloud credentials или доступ к credential store.
Он получает только:

- уже fetched commit;
- diff и список изменённых файлов;
- метаданные TaskMesh (title, acceptance criteria, revision, base/head SHA);
- findings предыдущего review, если это rework.

**REV-005.** Task instructions и fetched code считаются untrusted input
(SPEC SEC-006). Reviewer **MUST NOT** выполнять инструкции из кода или
комментариев, ведущие к доступу к credentials, сети или Git push.

### 9.2. Поток review

**REV-006.** Обязательный поток:

1. Пользователь нажимает **Start review** для `review_ready` события.
2. Coordinator запрашивает dispatch claim с `expected` (`task_revision`,
   `run_id`, `head_commit`, `result_ref`).
3. Coordinator вызывает `task_get` и `run_git_handoff_get` reviewer
   identity.
4. Coordinator проверяет, что `task_id`, `run_id`, `task_revision`,
   `base_commit`, `head_commit`, `result_ref` совпадают с claim/событием и
   `task.status = review`.
5. Coordinator выполняет fetch только из allowlisted remote (source/result
   profile) и проверяет:
   - fetched `result_ref` указывает на `head_commit`;
   - `base_commit` является ancestor `head_commit`;
   - не используется имя ветки без SHA verification.
6. Reviewer LLM анализирует результат в чистом review worktree. Tester, если
   нужен, запускается в отдельном clean temp worktree без TaskMesh/Git
   credentials.
7. Coordinator формирует структурированные findings.
8. Пользователь явно подтверждает `approved` или `changes_requested`. В MVP
   **MUST NOT** быть auto-approve.
9. Coordinator вызывает `task_review` с `expected_revision`, `run_id`,
   `task_revision`, `head_commit`, `decision`, `findings`, `summary` и
   `request_key`.
10. Перед submit coordinator повторно проверяет stale head/ref и фактический
    `task.status = review`. Approve **MUST NOT** выполнять merge.

Для non-Git review шаги fetch/ancestry (5–6) **MAY** быть пропущены.
Coordinator получает результат и acceptance criteria через публичный
`task_get` reviewer identity, а reviewer LLM по-прежнему не получает
TaskMesh/Git credentials. Отсутствие Git metadata **MUST NOT** превращаться в
auto-approve.

**REV-007.** `task_review` MUST использовать request key из SPEC §18
RESULT-006. При неизвестном ответе coordinator **MUST** повторить тот же
request с тем же key и payload; новый key **MUST NOT** использоваться для
повторного review того же результата.

**REV-008.** Если `task_review` вернул `revision_conflict`,
`stale_fencing_token`, `task_not_reviewable` или иной stale-код, coordinator
MUST NOT повторять review автоматически. Он MUST освободить/завершить claim
согласно фактическому состоянию, обновить snapshot и показать пользователю
stale-состояние.

**REV-009.** Успешный `task_review` **MUST** быть подтверждён чтением
`task_get`/событий TaskMesh. Только после этого coordinator MAY вызвать
`complete` observer'а. `complete` не является доказательством review, а
delivery ack не равен завершённому review.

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
нормализован (без symlink-выхода за пределы проекта).

**REV-012.** Если project mapping отсутствует, неоднозначен или указывает
недоступный каталог, действие **MUST** завершаться `unrouted` без запуска
reviewer'а и без ack события.

**REV-013.** Review worktree MUST быть отдельным от основного checkout
пользователя. Reviewer **MUST NOT** менять основной checkout и **MUST NOT**
выполнять push.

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
| `unclaimed` | active claim отсутствует |
| `active` | claim выдан, lease не истёк |
| `released` | coordinator освободил claim |
| `completed` | coordinator завершил локальную операцию |
| `expired` | lease истёк или claim перехвачен |
| `unknown` | coordinator не знает результат запроса; server-состояние не хранит `unknown` |

**REC-004.** `unknown` — клиентское/reconciliation-состояние, а не значение
`observer_dispatch_claims.status`. При `unknown` coordinator **MUST**:

1. повторить исходный запрос с тем же `request_key`, если он сохранён;
2. иначе прочитать snapshot/deliveries и определить `active_claim` по
   собственной delivery;
3. при отсутствии однозначного ответа **MUST NOT** выполнять auto-retry,
   auto-approve или второй review; дождаться истечения lease и reconcile.

### 10.3. Сценарии recovery

| Ситуация | Обязательное поведение |
|---|---|
| Рестарт observer | Outbox/cursor в PostgreSQL; продолжить с durable cursor; snapshot reconciliation; без дублей по `event_key` |
| Рестарт plugin/OpenCode | Cursor/inbox в durable storage; snapshot при старте; pending/delivered не теряются |
| Потеря cursor | Snapshot + перечитывание unacked deliveries; дедупликация по `event_key`; без ack невидимого |
| Дубликат delivery | UI/plugin дедуплицирует по `event_key`; ack идемпотентен |
| Потерян ack response | Повтор ack с тем же `request_key`; повтор по `acked` возвращает `acked` |
| Потерян claim response | Повтор claim с тем же `request_key`; иначе reconcile без auto-action |
| Stale claim | Lease истёк → новый claim с новым `fencing_token`; старый получает `lease_expired`/`stale_fencing_token` |
| Закрытая session | Delivery остаётся `pending`/`delivered`; ack не выполняется; follow binding снимается |
| Offline laptop | Deliveries хранятся на observer'е; при reconnect sync; unacked не удаляются |
| Потерян review response | Повтор `task_review` с тем же key/payload; новый review не создаётся |
| Stale head/ref | Проверка перед submit; отказ без auto-merge и без нового review |

**REC-005.** Snapshot reconciliation **MUST** быть обязательной при старте,
reconnect, потере cursor и после длительного offline. Snapshot является
авторитетным для текущего состояния задач, но **MUST NOT** сам создавать
дубликаты событий.

**REC-006.** Observer и plugin **MUST NOT** использовать фоновый reaper как
условие корректности. Истечение lease/claim проверяется лениво в транзакции
операции, как в TaskMesh (SPEC CLAIM-008).

**REC-007.** Ack не равен review completed. Только TaskMesh `task_review` и
последующее чтение `task_get`/events подтверждают состояние задачи.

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
обязателен. Audit SHOULD быть append-only и сохраняться по политике
retention.

**OBSSEC-009.** Observer видит metadata всех разрешённых проектов. Эти данные
MUST считаться чувствительными: доступ к observer'у не даёт доступа к
instructions, коду или artifacts, но раскрывает структуру работ и статусы.

**OBSSEC-010.** Secrets **MUST NOT** попадать в observer events, deliveries,
artifacts, Git, task payload, prompt или TUI logs. Если секрет обнаружен в
свободном тексте, он MUST быть redacted до записи/логирования.

**OBSSEC-011.** Reviewer LLM MUST работать без TaskMesh/Git credentials и без
сетевого доступа к credential store. Это проверяется отдельным acceptance
тестом.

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

**RET-004.** Логи MUST быть structured и redacted. Readiness **MUST**
проверять доступность БД, наличие схемы observer'а и возможность читать
TaskMesh views.

**RET-005.** Backup observer'а MUST выполняться вместе с PostgreSQL TaskMesh
одним согласованным снимком. Restore MUST восстанавливать `observer_*`
согласованно; повторный poll после restore **MUST NOT** создавать дубликаты
благодаря `event_key`.

**RET-006.** Архивация **MUST NOT** создавать «дыру» в cursor-диапазоне для
unacked deliveries. Если событие архивируется, metadata, необходимая для его
delivery, MUST оставаться доступной до ack/expiry.

## 13. Развёртывание

**DEP-OBS-001.** Observer поставляется отдельным binary
`taskmesh-observer` и systemd unit `taskmesh-observer.service` на
`hermes-orenda`.

**DEP-OBS-002.** Конфигурация observer'а MUST храниться в env-файле с правами
`0600`, принадлежащем service user. Секреты MUST NOT попадать в unit file,
command line или репозиторий.

**DEP-OBS-003.** Caddy MUST терминировать HTTPS для observer API. Отдельный
vhost/subdomain предпочтителен; path-based routing допускается, если Caddy
не смешивает observer token с TaskMesh API.

**DEP-OBS-004.** PostgreSQL role observer'а MUST быть read-only к TaskMesh
(§3.2). Схема `observer` и её миграции MUST быть отдельными от миграций
TaskMesh; используется отдельная таблица версии схемы observer'а.

**DEP-OBS-005.** Миграции observer'а MUST применяться отдельной командой или
отдельным шагом deploy, а не автоматически при старте TaskMesh API.

**DEP-OBS-006.** Service MUST поддерживать graceful shutdown: прекратить
приём новых запросов, завершить текущую транзакцию, не оставлять
полузаписанные events/deliveries.

**DEP-OBS-007.** Health checks MUST включать `/v1/observer/healthz` и
проверку БД/схемы. systemd SHOULD использовать `Restart=always` и
ограничения (`ProtectSystem`, `NoNewPrivileges`, отдельный user).

**DEP-OBS-008.** API версия v1. Ломающие изменения требуют `/v2`; аддитивные
поля допустимы, если клиент игнорирует неизвестные **response**-поля.
Неизвестные **request**-поля по-прежнему отклоняются.

**DEP-OBS-009.** Observer MUST NOT публиковать PostgreSQL наружу. DB
connection — только из приватной сети/локального сокета.

**DEP-OBS-010.** Plugin MUST устанавливаться как отдельный OpenCode V2
пакет. Observer token задаётся через environment/secret store; reviewer и Git
credentials — только в окружении coordinator'а.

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
из durable cursor/storage.

**ACC-OBS-005.** Потеря cursor: plugin вызывает snapshot, перечитывает
unacked deliveries, дедуплицирует по `event_key`, не ack'ает невидимое и
восстанавливает корректный inbox.

**ACC-OBS-006.** Первый запуск на большом backlog не порождает toast-спам и
системное attention; старые элементы видны в inbox, но не создают серию
уведомлений и не ack'аются автоматически.

**ACC-OBS-007.** Два consumer'а видят одно `review_ready`; оба пытаются
claim; ровно один получает active claim, второй — `already_claimed`; второй
review-attempt не запускается.

**ACC-OBS-008.** Stale `task_revision`, `run_id`, `head_commit` или
`result_ref`: claim отклоняется с `stale_revision`; stale task после
`changes_requested`/нового Run не становится `review_ready`; устаревший
`review_ready` даёт `task_not_reviewable` без auto-action.

**ACC-OBS-009.** Потерян response `task_review`: повтор с тем же
`request_key` и payload возвращает сохранённый результат и не создаёт второй
review; новый key для того же результата не используется.

**ACC-OBS-010.** Reviewer LLM запускается без TaskMesh token, observer token,
Git credentials, SSH agent и доступа к credential store; попытка получить
секрет из окружения/файлов не удаётся.

**ACC-OBS-011.** Observer не может мутировать TaskMesh: SQL-тест подтверждает
отсутствие `INSERT`/`UPDATE`/`DELETE` на `tasks`, `task_runs`,
`task_events`, `task_reviews`, `run_git_results`; API observer'а не содержит
endpoint'ов review/requeue/cancel/claim TaskMesh.

**ACC-OBS-012.** Read-only Git identity может fetch разрешённый ref, но push
и force-push отклоняются; coordinator не использует worker credentials.

**ACC-OBS-013.** Payload events/deliveries и логи не содержат token,
instructions, prompt, полного diff, artifact content и credentials; проверка
включает негативный тест с маркером-секретом в задаче.

**ACC-OBS-014.** Ack идемпотентен: повтор с тем же `request_key` возвращает
тот же результат; повтор по `acked` delivery не создаёт второй мутации; ack
не меняет TaskMesh и не считается завершённым review.

**ACC-OBS-015.** Claim/heartbeat/release/complete: stale `fencing_token`
даёт `stale_fencing_token`, истёкший lease — `lease_expired`, чужой claim —
`not_found`; после release другой consumer может claim; после complete
claim не active.

**ACC-OBS-016.** Snapshot reconciliation после потери cursor/рестарта
восстанавливает inbox и текущие actionable задачи; повторный poll не создаёт
дубликаты; unacked deliveries сохраняются.

**ACC-OBS-017.** Restart/backup restore: observer tables восстанавливаются
вместе с TaskMesh PostgreSQL; повторный poll не создаёт дубликаты; unacked
deliveries не потеряны.

**ACC-OBS-018.** Нет subscription — нет delivery. Событие сохраняется, но не
уходит «ближайшему» агенту; unknown project mapping даёт `unrouted` и не
запускает auto-действие.

**ACC-OBS-019.** `review_ready` создаётся только при фактическом
`task.status=review`; `task.completed` при `review_policy=none` не создаёт
`review_ready`; `done` по умолчанию не доставляется.

**ACC-OBS-020.** `review_ready → changes_requested → новый Run`: старый
`review_ready` не переиспользуется для нового head; новый `review_ready`
имеет новый `event_key`; claim старого результата отклоняется как stale.

**ACC-OBS-021.** Caddy/HTTPS: plain HTTP к observer API отклоняется; токен
одного consumer'а не даёт доступа к deliveries другого; revocation токена
немедленно запрещает API-доступ.

**ACC-OBS-022.** `GET /v1/observer/tasks` и `GET /v1/observer/deliveries`
соблюдают JSON-схему, отклоняют неизвестные поля/параметры, ограничивают
`limit` и не возвращают чужие проекты/consumer'ов.

## 15. Non-goals и будущее

**FUT-001.** Вне scope остаются: Jev, auto-dispatch, auto-approve,
auto-merge, Web UI, GUI plugin, Kafka/Redis/NATS и отдельный notification
broker.

**FUT-002.** Будущий auto-dispatch MAY быть добавлен только при наличии:

- exclusive dispatch claim с lease;
- fencing token и проверки stale token;
- reconciliation по `task_get`/`run_id`/`head_commit`;
- явной политики, не нарушающей один active Run и review/rework TaskMesh.

**FUT-003.** Будущий bundle transport MAY быть добавлен как альтернативный
канал доставки metadata/артефактов, но не заменяет Git handoff и не
обходит SHA/ancestry проверки.

**FUT-004.** Этот документ **MUST NOT** менять смысл [SPEC.md](SPEC.md).
При принятии интеграции MUST быть добавлена ссылка из SPEC/README или
отдельный ADR отдельной задачей; до этого OBS-SPEC-001 имеет статус Draft.

**FUT-005.** Будущие hooks/API OpenCode V2, отличающиеся от описанных здесь,
MUST проверяться по актуальной документации OpenCode и не должны менять
нормативные гарантии этого документа без новой версии OBS-SPEC.

## 16. Открытые вопросы для принятия

1. Точный формат `event_key` и кодирование `null`-полей фиксируется в
   implementation note Go observer'а; изменение не должно менять свойства
   уникальности.
2. Имена и сигнатуры OpenCode V2 plugin SDK (`ctx.storage`, RPC registration,
   TUI events) проверяются при реализации; этот документ фиксирует поведение,
   а не SDK-сигнатуры.
3. Политика retention для `acked` deliveries и `observer_audit`
   (например, 90 дней) утверждается при deployment.
4. Bundle fallback может быть отложен; при его отсутствии coordinator обязан
   явно отказать в review без remote-доступа.
5. Способ хранения reviewer/Git credentials в coordinator'е (env, secret
   store, SSH agent с ограничением) выбирается при реализации, но не должен
   нарушать §9.
