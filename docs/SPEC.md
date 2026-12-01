# TaskMesh — спецификация v0.1

- **Статус:** baseline для реализации; код ещё не создан.
- **Дата:** 2026-12-01.
- **Назначение:** сервер задач на VPS для параллельной работы произвольных ИИ-harness.
- **Источник истины:** этот документ. Выбор архитектурных компромиссов описан в [DECISIONS.md](DECISIONS.md).

## 1. Нормативный язык

Слова **MUST**, **MUST NOT**, **SHOULD** и **MAY** обозначают соответственно обязательное требование, запрет, рекомендацию и допустимую возможность.

Требования имеют стабильные идентификаторы. Изменение смысла требования требует обновления спецификации и связанных проверок.

## 2. Цели

1. Позволить агентам создавать, просматривать, захватывать, выполнять и завершать задачи.
2. Обеспечить параллельную работу без двойного владения одной задачей.
3. Поддержать desktop-, IDE-, CLI- и headless-harness через стандартные протоколы.
4. Не требовать разработки адаптера, plugin или wrapper для подключения нового harness.
5. Поддерживать как работу над разными проектами, так и независимые задачи в одном репозитории.
6. Сохранять историю попыток, результатов, ошибок и административных действий.
7. Безопасно восстанавливать ownership после сбоев процессов, сети и API.

## 3. Нефункциональные принципы

- Простой контур на одном VPS важнее преждевременной горизонтальной масштабируемости.
- PostgreSQL является единственным источником истины для состояния задач и ownership.
- Исполнение задач считается **at-least-once**.
- Подключение без разработки не означает одинаковые execution guarantees для всех клиентов.
- UI не нужен: машиночитаемые интерфейсы являются основными.
- Опасные side effects не должны становиться неявным следствием обычного task claim.

## 4. Не входит в baseline

- Web dashboard или другой специально разработанный UI.
- Обязательные harness-specific plugins, extensions, SDK или wrappers.
- Exactly-once выполнение произвольных задач и внешних операций.
- Принудительная остановка произвольного desktop-приложения.
- Полноценная OS sandbox для универсального MCP/HTTP-клиента.
- Автоматический merge, production deploy и запуск миграций.
- Строгий глобальный FIFO.
- Redis, Kafka, Kubernetes и отдельный workflow engine.
- Автономная интеграция полностью закрытого приложения без программного интерфейса.

## 5. Термины

| Термин | Определение |
|---|---|
| Harness | Любое приложение агента: desktop, IDE, CLI или headless |
| Agent | Зарегистрированная в TaskMesh логическая identity с credentials и правами |
| Client | Конкретное MCP/HTTP-подключение агента; не обязано совпадать с процессом harness |
| Task | Описание работы и её текущее агрегированное состояние |
| Run | Конкретная попытка выполнения задачи |
| Lease | Ограниченное по времени право run сохранять ownership без takeover |
| Fencing token | Монотонно увеличивающийся номер ownership внутри задачи |
| Workspace | Логическая рабочая область, заявленная клиентом или runner |
| Resource | Именованный разделяемый ресурс, требующий координации |
| Coordinated execution | Универсальное MCP/HTTP-выполнение без обязательного supervisor |
| Managed execution | Выполнение через runner, управляющий процессом и workspace |
| Takeover | Атомарное закрытие истёкшего run и создание нового run |

## 6. Общая архитектура

```text
                               VPS
                    ┌───────────────────────┐
                    │ Caddy / TLS           │
                    │ TaskMesh API          │
                    │  ├─ Remote MCP        │
                    │  ├─ REST/OpenAPI      │
                    │  └─ Service layer     │
                    │ PostgreSQL            │
                    │ Artifact storage      │
                    └───────────┬───────────┘
                                │
             ┌──────────────────┼───────────────────┐
             │                  │                   │
       Remote MCP          REST/HTTP        Managed runner
             │                  │                   │
       Desktop / IDE /     Shell-capable      Pi, headless
       CLI harness          harness           или другой harness
```

### 6.1. Обязательные компоненты

- API service с общим service layer для MCP и REST;
- PostgreSQL;
- Remote MCP endpoint;
- versioned REST API и OpenAPI document;
- per-agent authentication и authorization;
- persistent local artifact storage на VPS для MVP.

### 6.2. Необязательные компоненты

- generic `agentctl`;
- local agent-node для более точного heartbeat и workspace binding;
- native harness connectors;
- managed runner;
- S3-compatible artifact storage;
- внешние metrics/alerting systems.

Эти компоненты MUST NOT становиться скрытым обязательным условием базового MCP/HTTP-сценария.

## 7. Требования подключения без разработки

### CONN-001. Remote MCP

TaskMesh MUST предоставлять Remote MCP через стандартный Streamable HTTP transport.

Стандартный MCP-клиент должен подключиться путём настройки endpoint и credentials, без harness-specific кода.

### CONN-002. REST/OpenAPI

TaskMesh MUST публиковать versioned REST API и актуальный OpenAPI document. Harness с HTTP или shell capability должен иметь возможность выполнить тот же жизненный цикл без MCP.

### CONN-003. Без обязательной локальной установки

Базовый MCP-сценарий MUST NOT требовать локального daemon, wrapper, plugin или runner.

### CONN-004. Единый сервисный слой

MCP tools и REST endpoints MUST вызывать одни и те же команды предметной области. Дублирование state machine в транспортных адаптерах запрещено.

### CONN-005. Универсальные инструкции

TaskMesh MUST предоставлять harness-neutral agent instructions через MCP instructions и отдельный текстовый документ для HTTP-клиентов.

### CONN-006. Настройка не считается разработкой

Допускается ручная настройка MCP URL, bearer token, environment variable или OpenAPI URL. Написание нового integration code не допускается как условие подключения.

### CONN-007. Ограничение закрытых приложений

Приложение без MCP, HTTP, shell, SDK или plugin API MAY использоваться только с внешней ручной помощью. GUI automation не входит в baseline.

## 8. Поддерживаемые сценарии

### 8.1. Работа через Remote MCP

1. Оператор создаёт agent identity и credentials.
2. Пользователь добавляет MCP URL и credentials в harness.
3. Агент вызывает `task_list`, `task_claim` или `task_create`.
4. Агент выполняет работу и сообщает результат через MCP.

### 8.2. Работа через HTTP/shell

1. Пользователь передаёт агенту API URL, credentials и universal agent instructions.
2. Агент использует OpenAPI и HTTP requests.
3. Применяются те же ownership, lease и idempotency rules.

### 8.3. Несколько harness на одной машине

Каждый независимый исполнитель SHOULD иметь отдельную agent identity. Несколько harness MAY работать одновременно над разными проектами или над разными workspace одного репозитория.

### 8.4. Несколько harness на разных машинах

TaskMesh не различает локальные и удалённые клиенты по типу устройства. Доступ определяется identity, project scopes, capabilities и execution policy.

### 8.5. Managed execution

Runner MAY запускать headless harness и получать `managed`-задачи. Managed runner использует тот же протокол claim/run, но дополнительно доказывает capability `managed_execution`.

## 9. Модель Task

Минимальные поля:

| Поле | Назначение |
|---|---|
| `id` | Стабильный UUID задачи |
| `revision` | Номер immutable revision содержимого |
| `project_id` | Проектная область и authorization boundary |
| `title` | Краткое название |
| `instructions` | Markdown/текстовый бриф |
| `acceptance_criteria` | Машиночитаемый список критериев |
| `status` | Агрегированное состояние |
| `priority` | Целочисленный приоритет |
| `required_capabilities` | Необходимые возможности исполнителя |
| `execution_policy` | `any` или `managed` |
| `review_policy` | `none` или `required` |
| `workspace_mode` | `none`, `read` или `write` |
| `exclusive_resources` | Имена глобальных эксклюзивных ресурсов |
| `max_attempts` | Максимальное число runs |
| `lease_seconds` | Настройка аренды |
| `available_at` | Не раньше какого времени задача доступна |
| `current_run_id` | Текущий активный run, если существует |
| `fencing_seq` | Последний выданный fencing token |
| `context` | Repo URL, base revision и другие структурированные данные |
| `created_by` | Agent или operator, создавший задачу |
| `created_at`, `updated_at` | Server timestamps |

Secrets MUST NOT помещаться в `instructions`, `context`, acceptance criteria или metadata.

### 9.1. Изменение Task

Изменение брифа, критериев или execution parameters создаёт новую `revision`.

Claim сохраняет snapshot revision в Run. Изменение Task MUST NOT незаметно менять содержание уже выполняемого Run.

MVP-политика изменения активной задачи:

- изменение применяется к следующему run;
- оператор MAY отдельно запросить cancel текущего run;
- результат run всегда содержит `task_revision`, по которой он выполнен.

## 10. Модель Run

| Поле | Назначение |
|---|---|
| `id` | UUID попытки |
| `task_id` | Задача |
| `task_revision` | Immutable snapshot revision |
| `task_snapshot` | Бриф и execution context на момент claim |
| `agent_id` | Владелец |
| `client_instance_id` | Необязательный client-provided correlation ID |
| `attempt` | Номер попытки |
| `fencing_token` | Текущий ownership token задачи |
| `status` | Состояние попытки |
| `lease_expires_at` | Время возможности takeover |
| `workspace` | Заявленный workspace binding |
| `verification_level` | `self_reported` или `runner_attested` |
| `result` | Summary, checks и structured outcome |
| `error` | Классифицированная ошибка |
| `started_at`, `finished_at` | Server timestamps |

Run MUST создаваться в той же транзакции, что и переход Task в `running`.

## 11. Статусы

### 11.1. Task

| Статус | Значение |
|---|---|
| `pending` | Зависимости ещё не выполнены |
| `ready` | Задача доступна для claim |
| `running` | Существует текущий активный run |
| `blocked` | Нужен ответ оператора или внешнее решение |
| `review` | Результат сдан и ожидает review |
| `done` | Результат принят |
| `failed` | Терминальная ошибка или исчерпаны попытки |
| `cancelled` | Задача отменена |

### 11.2. Run

| Статус | Значение |
|---|---|
| `active` | Текущий run задачи |
| `succeeded` | Результат принят сервером |
| `failed` | Попытка завершилась ошибкой |
| `blocked` | Попытка остановлена до ответа оператора |
| `released` | Владелец вернул задачу без результата |
| `expired` | Попытка закрыта при takeover или recovery |
| `cancelled` | Попытка отменена |

### 11.3. Основные переходы

```text
pending ──dependencies done──> ready
ready ──claim──> running
running ──complete, review none──> done
running ──complete, review required──> review
running ──retryable failure──> ready с available_at
running ──permanent failure──> failed
running ──attempts exhausted──> failed
running ──block──> blocked
running ──release──> ready
running ──takeover──> running с новым Run
review ──approve──> done
review ──changes requested──> ready или running новым Run
любой нефинальный статус ──cancel──> cancelled
```

Переходы MUST быть атомарными и записывать audit event.

## 12. Зависимости

### DEP-001

Task с незавершёнными зависимостями MUST находиться в `pending` и MUST NOT выдаваться в claim.

### DEP-002

Зависимость считается выполненной только в статусе `done`.

### DEP-003

Создание цикла зависимостей MUST отклоняться с ошибкой `dependency_cycle`.

### DEP-004

Если зависимость стала `failed` или `cancelled`, зависимая задача переводится в `blocked` с machine-readable reason. Автоматического выполнения поверх невыполненной зависимости нет.

### DEP-005

Review MAY оформляться как отдельная задача, связанная зависимостью с исходной.

## 13. Claim и scheduling

### CLAIM-001. Атомарность

Claim MUST выполняться в одной PostgreSQL transaction:

1. выбрать доступного кандидата;
2. заблокировать task row через `FOR UPDATE SKIP LOCKED`;
3. проверить status, dependencies, capabilities, execution policy, resources и workspace;
4. при необходимости атомарно закрыть истёкший run;
5. увеличить `fencing_seq`;
6. создать Run;
7. создать locks;
8. обновить Task;
9. записать event;
10. commit.

### CLAIM-002. Один активный Run

Database constraint MUST обеспечивать не более одного активного Run на Task.

### CLAIM-003. Нет задачи

Если подходящей задачи нет, REST возвращает `204 No Content`, а MCP — структурированный результат `claimed: false`. Это не ошибка.

### CLAIM-004. Выбор задачи

MVP ordering: `priority DESC`, затем `created_at ASC`. Строгий FIFO не гарантируется из-за locks, capabilities, dependencies и parallel claims.

### CLAIM-005. Claim конкретной задачи

Клиент MAY передать `task_id`. Невозможность claim возвращает стабильный machine-readable reason.

### CLAIM-006. Claim следующей задачи

Клиент MAY запросить следующую подходящую задачу. Сервер учитывает project scopes и capabilities identity; client MAY дополнительно сузить capabilities для конкретного claim.

### CLAIM-007. Истёкший run

Task в `running` с истёкшей арендой MAY быть выбран для takeover. Старый Run закрывается как `expired`, fencing token увеличивается.

### CLAIM-008. Независимость от reaper

Корректность и возможность recovery MUST NOT зависеть от периодического background process. Reaper MAY использоваться для диагностики и housekeeping, но claim сам обрабатывает истёкшие runs.

## 14. Lease, heartbeat и fencing

### LEASE-001. Серверное время

Все lease timestamps вычисляются сервером/PostgreSQL. Клиентские часы не используются для принятия ownership decisions.

### LEASE-002. Явный heartbeat

MCP и REST MUST предоставлять `task_heartbeat`. Heartbeat содержит `run_id` и `fencing_token`.

### LEASE-003. Activity

`task_progress` и другие осмысленные run mutations MAY продлевать lease по тем же правилам. Простые read operations не обязаны продлевать lease.

### LEASE-004. Текущий истёкший run

Если takeover ещё не произошёл, heartbeat текущего Run MAY восстановить lease. Операция блокирует task row и сериализуется с claim:

- heartbeat первым → lease продлён, takeover не требуется;
- takeover первым → старый heartbeat получает `lease_lost`.

### LEASE-005. Проверка владения

Каждая run mutation MUST проверять:

- authenticated agent соответствует владельцу;
- run является текущим активным run задачи;
- fencing token совпадает;
- задача и run не находятся в запрещающем терминальном/cancelled состоянии.

### LEASE-006. Потеря ownership

После takeover старый Run получает `lease_lost` при heartbeat и `stale_fencing_token`/`lease_lost` при попытке mutation. Его результат MUST NOT изменять новую попытку.

### LEASE-007. Нет транспортной иллюзии жизни

MCP connection, открытый HTTP socket или живой desktop process MUST NOT автоматически считаться доказательством активного выполнения.

### LEASE-008. Настраиваемые TTL

Coordinated и managed runs SHOULD иметь разные настраиваемые TTL. Начальные значения выбираются при реализации и документируются в deployment configuration; корректность не должна зависеть от конкретного значения.

### LEASE-009. Отсутствие гарантированного background heartbeat

Universal MCP/HTTP client не обязан иметь supervisor. Инструкции SHOULD требовать heartbeat на checkpoints, но система MUST рассчитывать на TTL и fencing, а не на дисциплину модели.

## 15. Workspace coordination

### WS-001. Workspace binding

Claim MAY содержать:

```json
{
  "host_id": "local-machine",
  "workspace_id": "/home/user/work/project-a",
  "client_instance_id": "optional-client-uuid"
}
```

`workspace_id` — стабильный идентификатор внутри `host_id`, не обязательно канонический путь.

### WS-002. Обязательность

Для Task с `workspace_mode=read` или `write` workspace binding обязателен. Иначе возвращается `workspace_required`.

### WS-003. Read/write locks

- Несколько read locks совместимы.
- Write lock несовместим с read и write locks того же `host_id + workspace_id`.
- Lock освобождается при завершении, release, cancel или takeover.

### WS-004. Advisory nature

Universal MCP/HTTP binding является advisory. Сервер не может проверить реальный cwd, symlink resolution или файловые операции closed-source desktop harness.

### WS-005. Managed workspace

Managed runner MUST создавать отдельный workspace на Run и canonicalize binding. Для Git-задач SHOULD использоваться отдельный worktree и уникальная ветка.

### WS-006. Один workspace в MVP

MVP поддерживает не более одного workspace binding на Run. Multi-root задачи SHOULD быть разделены либо использовать явные resource locks.

## 16. Resource locks

### RES-001

Task MAY объявлять глобальные `exclusive_resources`, например `deploy:staging` или `db:crm-schema`.

### RES-002

Один эксклюзивный resource может принадлежать только одному активному Run.

### RES-003

Несколько ресурсов захватываются в детерминированном лексикографическом порядке внутри claim transaction.

### RES-004

Долгоживущие locks хранятся в таблицах БД. PostgreSQL advisory locks MUST NOT удерживаться между HTTP requests.

### RES-005

Resource locks не доказывают отсутствие семантических конфликтов и не управляют участниками, работающими мимо TaskMesh.

## 17. Execution policies

### EXEC-001. `any`

Задачу может выполнять universal MCP/HTTP client или managed runner. Результат universal client получает `verification_level=self_reported`.

### EXEC-002. `managed`

Claim разрешён только identity с server-verified capability `managed_execution`. Runner должен обеспечить:

- независимый heartbeat;
- отдельный process/container на Run;
- изолированный workspace;
- остановку process tree;
- сохранение результата до server acknowledgement;
- обработку `lease_lost` и cancel;
- resource limits, заданные конфигурацией.

### EXEC-003. Side effects

Обычный claim не даёт права на production deploy, миграции или произвольные внешние необратимые операции. Такие операции требуют отдельной authorization/approval flow вне MVP.

### EXEC-004. Отмена universal client

Cancel для universal client cooperative: клиент узнаёт об отмене при следующем run request. Принудительная остановка не обещается.

### EXEC-005. Прогресс и liveness

Heartbeat обозначает ownership, но не доказывает semantic progress. Managed runner SHOULD дополнительно поддерживать max run duration и no-progress timeout.

## 18. Результат и review

### RESULT-001

Complete принимает как минимум:

- `outcome`;
- `summary`;
- список checks;
- artifacts references;
- optional Git branch/commit/base revision;
- idempotency key.

### RESULT-002

Universal client результат является `self_reported`. TaskMesh MUST NOT выставлять независимую верификацию только на основании текста агента.

### RESULT-003

Managed runner MAY выставлять `runner_attested`, но это всё ещё не заменяет внешний CI/reviewer.

### RESULT-004

Для `review_policy=required` успешный Run переводит Task в `review`; в `done` задачу переводит отдельное review action.

### RESULT-005

Workspace, commit и artifacts SHOULD сохраняться до окончания review или истечения retention.

## 19. Идемпотентность и повторное выполнение

### IDEM-001. Create

`POST /v1/tasks` и MCP `task_create` MUST принимать idempotency key. Уникальность включает agent identity и operation.

### IDEM-002. Payload conflict

Повтор ключа с другим payload возвращает `idempotency_conflict`.

### IDEM-003. Complete

Complete одного Run идемпотентен. Повтор после потери ответа возвращает сохранённый результат и не создаёт дополнительных событий/artifacts.

### IDEM-004. Events

Client-provided event IDs SHOULD поддерживаться для безопасного retry progress events.

### IDEM-005. External effects

TaskMesh не обещает exactly-once для внешних систем. Клиент обязан использовать external idempotency keys, reconciliation или approval.

### IDEM-006. Retry policy

Retryable failure использует exponential backoff с jitter и `max_attempts`. Permanent failure не повторяется автоматически.

## 20. REST API v1

Минимальный набор:

| Метод | Назначение |
|---|---|
| `POST /v1/tasks` | Создать задачу |
| `GET /v1/tasks` | Список с фильтрами и cursor pagination |
| `GET /v1/tasks/{id}` | Получить задачу |
| `PATCH /v1/tasks/{id}` | Создать новую revision |
| `POST /v1/tasks/{id}/cancel` | Отменить |
| `POST /v1/tasks/{id}/review` | Approve или request changes |
| `POST /v1/claims` | Claim конкретной или следующей задачи |
| `POST /v1/runs/{id}/heartbeat` | Продлить lease |
| `POST /v1/runs/{id}/events` | Добавить progress event |
| `POST /v1/runs/{id}/complete` | Завершить успешно |
| `POST /v1/runs/{id}/fail` | Сообщить ошибку |
| `POST /v1/runs/{id}/block` | Запросить вмешательство |
| `POST /v1/runs/{id}/release` | Вернуть задачу |
| `GET /v1/events?after=cursor` | Инкрементально читать события |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness |

API MUST быть versioned. Ошибки содержат стабильный `code`, человекочитаемое `message` и optional structured `details`.

Минимальные error codes:

```text
not_found
forbidden
project_forbidden
capability_mismatch
managed_execution_required
dependencies_unsatisfied
dependency_cycle
workspace_required
workspace_busy
resource_busy
task_not_claimable
no_active_run
lease_lost
stale_fencing_token
idempotency_conflict
revision_conflict
payload_too_large
rate_limited
```

## 21. MCP contract

MCP tools повторяют команды REST и возвращают структурированный JSON:

```text
task_create
task_list
task_get
task_claim
task_heartbeat
task_progress
task_complete
task_fail
task_block
task_release
task_create_subtask
task_cancel
```

### MCP-001

`task_claim` принимает optional `task_id`, workspace binding и client correlation data.

### MCP-002

Результат claim содержит Task snapshot, Run ID, fencing token и lease expiry.

### MCP-003

Отсутствие задачи не является MCP protocol error.

### MCP-004

Domain errors должны быть представлены структурированно, чтобы агент мог отличить `workspace_busy` от транспортного сбоя.

### MCP-005

MCP instructions описывают безопасный lifecycle, но не заменяют server-side enforcement.

## 22. Модель данных PostgreSQL

Минимальные сущности:

- `projects`;
- `agents`;
- `tasks`;
- `task_dependencies`;
- `task_runs`;
- `workspace_locks`;
- `resource_locks`;
- `task_events`;
- `artifacts`;
- `idempotency_records`.

### Обязательные ограничения и индексы

- partial unique index для одного active Run на Task;
- уникальность активного write workspace lock;
- уникальность активного exclusive resource lock;
- индексы очереди по status/priority/created_at;
- индекс по `lease_expires_at` для текущих runs;
- уникальность scoped idempotency key;
- foreign keys для dependencies/runs/events;
- cursor index для events.

Heartbeat не обязан создавать постоянную audit event при каждом вызове.

## 23. Authentication и authorization

### SEC-001

Каждый независимый агент SHOULD иметь отдельные credentials. MVP поддерживает bearer tokens через HTTPS; хранятся только token hashes.

### SEC-002

Scopes как минимум разделяют:

- чтение задач;
- создание;
- claim/execution;
- review;
- administration.

### SEC-003

Project allowlist ограничивает доступные identity проекты.

### SEC-004

MCP и REST используют одну authorization policy. Harness name не является auth identity.

### SEC-005

Secrets не попадают в Task, Run, events, artifacts или diagnostics. Логи SHOULD проходить redaction, но redaction не считается абсолютной гарантией.

### SEC-006

Task instructions и внешний контент считаются untrusted input. TaskMesh не предоставляет production credentials универсальным клиентам.

### SEC-007

MVP включает request size limits, artifact limits, event quotas и базовый rate limiting.

### SEC-008

Поддержка дополнительных стандартных MCP authorization flows MAY быть добавлена для совместимости с конкретными stock clients без harness-specific логики. Базовый bearer flow не должен зависеть от этой работы.

## 24. Failure semantics

| Ситуация | Обязательное поведение |
|---|---|
| Одновременные claims | Только один Run на Task |
| Исчезновение universal client | После TTL Task доступна для takeover |
| Heartbeat после takeover | `lease_lost` |
| Complete старого Run | Отклоняется |
| Потерян ответ create | Retry с тем же key возвращает исходную Task |
| Потерян ответ complete | Идемпотентный retry |
| API restart | Состояние сохраняется в PostgreSQL |
| Истёкший heartbeat до takeover | Lease может быть продлён текущим Run |
| Retryable failure | Backoff, новый Run до max attempts |
| Permanent failure | Task `failed` |
| Нужен человек | Task `blocked`, Run `blocked` |
| Cancel | Terminal cancel на сервере; universal stop cooperative |
| Side effect перед сбоем | Reconciliation/idempotency внешней операции |

## 25. Events, logs и artifacts

- События имеют монотонный cursor.
- Audit включает create, claim, takeover, transitions, review, cancel и admin recovery.
- Прогресс events ограничены по размеру и частоте.
- Большие logs хранятся как artifacts, а не как неограниченные JSONB records.
- Artifact paths уникальны для Run и immutable после завершения.
- Retention и garbage collection не должны удалять данные активного Run.
- В MVP artifacts находятся в persistent VPS volume; S3 MAY быть добавлен позже через storage interface.

## 26. Deployment и эксплуатация

Baseline deployment:

- один VPS;
- Docker Compose services: Caddy, API/MCP, PostgreSQL;
- PostgreSQL не опубликован наружу;
- persistent volumes для БД и artifacts;
- NTP на хосте;
- structured logs с `task_id`, `run_id`, `agent_id`;
- `/healthz` и `/readyz`;
- daily PostgreSQL backups;
- periodic restore drill;
- monitoring диска, числа active runs и expired leases.

API service SHOULD быть stateless, чтобы допустить реплики в будущем. Миграции БД выполняются отдельным контролируемым шагом.

## 27. Технологический baseline

Для первой реализации фиксируется:

- Python;
- FastAPI;
- SQLAlchemy;
- Alembic;
- PostgreSQL;
- официальный/поддерживаемый MCP SDK после проверки актуальной документации;
- Docker Compose;
- Caddy;
- pytest для тестов.

Выбор конкретных версий, async/sync database driver и способа запуска MCP SDK выполняется по актуальной документации на момент реализации и не меняет предметный протокол.

## 28. MVP scope

### Входит

1. Projects, agents и bearer authentication.
2. Task CRUD и revisions.
3. Runs, claim, heartbeat, complete/fail/block/release/cancel.
4. Lease takeover и fencing.
5. Idempotency create/complete.
6. Dependencies и cycle prevention.
7. Workspace и exclusive resource locks.
8. REST/OpenAPI.
9. Remote MCP с полным task lifecycle.
10. Events и базовые artifacts.
11. Docker Compose deployment.
12. Concurrency и recovery tests.
13. Backup/restore procedure.

### Не входит

- Managed runner implementation.
- Native plugins для отдельных harness.
- Local agent-node.
- Generic GUI.
- Автоматический merge/deploy.
- S3.
- OAuth/OIDC authorization server.
- Strict global fair scheduling.

`execution_policy=managed` резервируется в модели, но до появления runner такие задачи не могут быть claimed и должны возвращать понятный scheduling reason.

## 29. Критерии приёмки MVP

### ACC-001. Стандартный MCP без разработки

Stock MCP client подключается по URL и bearer credentials и выполняет create → claim → progress → complete без локального TaskMesh-specific кода.

### ACC-002. HTTP без MCP

Harness с shell capability может выполнить тот же lifecycle через документированный OpenAPI.

### ACC-003. Один ownership

50 параллельных requests на claim одной Task создают ровно один активный Run; остальные получают корректный no-claim/conflict result.

### ACC-004. Параллельные задачи

N задач и M клиентов не приводят к дублированию ownership; независимые задачи выполняются параллельно.

### ACC-005. Takeover

Истёкший Run закрывается новым claim, fencing token увеличивается, старый client не может отправить heartbeat/complete.

### ACC-006. Heartbeat/takeover race

Повторяемый concurrency test подтверждает один из двух допустимых исходов и отсутствие промежуточного двойного ownership.

### ACC-007. Идемпотентность

Повтор create с тем же key/payload возвращает ту же Task; другой payload даёт conflict. Повтор complete не создаёт новых переходов.

### ACC-008. Зависимости

Задача не выдаётся до `done` зависимостей; цикл отклоняется; failed dependency блокирует потомка.

### ACC-009. Workspace

Два write claims одного `host_id + workspace_id` не могут сосуществовать. Разные workspaces и совместимые read locks работают параллельно.

### ACC-010. Resources

Эксклюзивный resource выдаётся одному Run и освобождается при terminal transition.

### ACC-011. Revision snapshot

Изменение Task не меняет snapshot активного Run; результат указывает исходную revision.

### ACC-012. Authorization

Agent не может читать/claim задачи запрещённого проекта и не может изменить чужой Run.

### ACC-013. Cancel и restart

Cancel отражается в следующем client response; рестарт API не создаёт дублей и не теряет ownership.

### ACC-014. Нет скрытой зависимости от адаптеров

Все предыдущие сценарии выполняются без OpenCode/Qwen/Pi-specific plugins и без обязательной обёртки.

### ACC-015. Restore

PostgreSQL backup восстанавливается на чистом контуре; проверяются Tasks, Runs, fences, locks и metadata artifacts.

## 30. Последующие этапы

1. Generic `agentctl` как удобный OpenAPI client.
2. Managed runner и reference headless execution.
3. Local agent-node для automatic session/workspace binding.
4. Дополнительные стандартные MCP authorization flows.
5. S3 artifacts.
6. Metrics, quotas и scheduling improvements.
7. Отдельный side-effect executor с fencing-aware authorization.
8. Merge queue для coding workflows.

Эти этапы MUST NOT менять базовое свойство: новый harness подключается к TaskMesh через стандартный MCP или OpenAPI без предварительной разработки адаптера.
