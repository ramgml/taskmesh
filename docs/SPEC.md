# TaskMesh — спецификация v0.1

- **Статус:** baseline `v0.1`; MVP реализован и влит в `main`. Документ остаётся нормативным источником истины: изменение смысла требования требует обновления спецификации и связанных проверок.
- **Дата:** 2026-12-01. Актуализация статуса: 2026-12-04.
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
        ┌───────────────────────┼────────────────────┐
        │                       │                    │
  Remote MCP               REST/HTTP          Managed runner
        │                       │                    │
        │                  Shell-capable        Pi, headless
        │                     harness              или другой harness
        │
        ├── подходящий stock Remote MCP client
        │
        └── универсальный taskmesh-mcp stdio client
            для harness без совместимого remote profile
```

### 6.1. Обязательные компоненты

- API service с общим service layer для MCP и REST;
- PostgreSQL;
- Remote MCP endpoint;
- versioned REST API и OpenAPI document;
- один универсальный `taskmesh-mcp` stdio client для stdio-only harness;
- per-agent authentication и authorization;
- persistent local artifact storage на VPS для MVP.

`taskmesh-mcp` является protocol client, а не harness adapter или launch wrapper. Он MUST NOT запускать harness и MUST NOT содержать ветвлений под OpenCode, Qwen, Pi или другое приложение.

### 6.2. Необязательные компоненты

- generic `agentctl`;
- local agent-node для более точного heartbeat и workspace binding;
- native harness connectors;
- managed runner;
- S3-compatible artifact storage;
- внешние metrics/alerting systems.

Эти компоненты MUST NOT становиться скрытым обязательным условием базового MCP/HTTP-сценария.

## 7. Требования подключения без разработки

### CONN-001. Remote MCP profile `R-MCP`

TaskMesh MUST предоставлять Remote MCP через стандартный Streamable HTTP transport и bearer authentication через HTTP `Authorization` header.

Клиент профиля `R-MCP` подключается путём настройки endpoint и credentials, без локального TaskMesh-кода.

### CONN-002. REST/OpenAPI profile `HTTP`

TaskMesh MUST публиковать versioned REST API и актуальный OpenAPI document. Harness с HTTP или shell capability должен иметь возможность выполнить тот же жизненный цикл без MCP.

### CONN-003. Локальные компоненты

Профиль `R-MCP` MUST NOT требовать локального daemon, wrapper, plugin, `taskmesh-mcp` или runner. Профиль `S-MCP` использует только универсальный `taskmesh-mcp` client; отдельный harness-specific компонент запрещён.

### CONN-004. Единый сервисный слой

MCP tools и REST endpoints MUST вызывать одни и те же команды предметной области. Дублирование state machine в транспортных адаптерах запрещено.

### CONN-005. Универсальные инструкции

TaskMesh MUST предоставлять harness-neutral agent instructions через MCP instructions и отдельный текстовый документ для HTTP-клиентов.

### CONN-006. Настройка не считается разработкой

Допускается ручная настройка MCP URL, bearer token, generic MCP command, environment variable или OpenAPI URL. Написание нового integration code не допускается как условие подключения.

### CONN-007. Ограничение клиентских профилей

TaskMesh обязан поддерживать любой harness, совместимый хотя бы с одним из трёх профилей, но не утверждает совместимость с произвольным MCP transport/auth сочетанием. Приложение без совместимого MCP profile, HTTP или shell MAY использоваться только с внешней ручной помощью. GUI automation не входит в baseline.

### CONN-008. Stdio MCP profile `S-MCP`

TaskMesh MUST поставлять один универсальный stdio MCP client `taskmesh-mcp`, который подключается к Remote MCP по HTTPS. Для настройки stock stdio-only harness достаточно указать generic command и credentials; предварительная разработка адаптера не требуется.

### CONN-009. Нет harness-specific кода

Все task lifecycle и event operations MUST быть доступны в каждом профиле без изменений сервера, `taskmesh-mcp` или harness под конкретное приложение. MCP artifacts гарантированы в пределах documented small-artifact limit; large-artifact upload/download требует `HTTP` profile и не считается нарушением MCP parity. Дополнительные standard authentication flows MAY добавляться как новые generic profiles.

## 8. Поддерживаемые сценарии

### 8.1. Bootstrap чистого контура

TaskMesh MUST поставлять встроенную administrative CLI `taskmesh-admin`, доступную в API container без optional `agentctl`.

Bootstrap команда создаёт initial project и agent с project scopes/capabilities, а также выводит новый token ровно один раз:

```text
taskmesh-admin bootstrap --project <project> --agent <agent>
```

Дополнительные команды MUST поддерживать создание project/agent и rotation/revocation token. Token hashes хранятся в БД; bootstrap secrets не пишутся в application logs.

### 8.2. Работа через Remote MCP

1. Оператор создаёт agent identity и credentials через `taskmesh-admin`.
2. Пользователь добавляет MCP URL и bearer credentials в совместимый harness.
3. Агент вызывает `task_list`, `task_claim` или `task_create`.
4. Агент выполняет работу и сообщает результат через MCP.

### 8.3. Работа через stdio MCP

1. Пользователь устанавливает универсальный `taskmesh-mcp` client без какого-либо harness-specific пакета.
2. В стандартной stdio MCP configuration harness указываются generic command, server URL и credentials.
3. `taskmesh-mcp` только транслирует стандартный MCP transport и не запускает/не контролирует harness.

### 8.4. Работа через HTTP/shell

1. Пользователь передаёт агенту API URL, credentials и universal agent instructions.
2. Агент использует OpenAPI и HTTP requests.
3. Применяются те же ownership, lease и idempotency rules.

### 8.5. Несколько harness на одной машине

Каждый независимый исполнитель SHOULD иметь отдельную agent identity. Несколько harness MAY работать одновременно над разными проектами или над разными workspace одного репозитория.

### 8.6. Несколько harness на разных машинах

TaskMesh не различает локальные и удалённые клиенты по типу устройства. Доступ определяется identity, project scopes, capabilities и execution policy.

### 8.7. Managed execution

Runner MAY запускать headless harness и получать `managed`-задачи. Managed runner использует тот же протокол claim/run, но дополнительно доказывает capability `managed_execution`.

## 9. Модель Task

Минимальные поля:

| Поле | Назначение |
|---|---|
| `id` | Стабильный UUID задачи |
| `revision` | Числовая версия конкурентности жизненного цикла; растёт при state-переходах |
| `project_id` | Проектная область и authorization boundary |
| `parent_task_id` | Необязательная иерархическая связь с родительской задачей |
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
| `max_attempts` | Максимум failed/expired runs до терминального `failed` |
| `failed_attempts` | Число завершившихся failure/expiry попыток |
| `lease_seconds` | Настройка аренды |
| `available_at` | Не раньше какого времени задача доступна |
| `current_run_id` | Текущий активный run, если существует |
| `fencing_seq` | Последний выданный fencing token |
| `context` | Дополнительные структурированные данные |
| `git_profile_id` | Необязательная ссылка на зарегистрированный Git remote profile |
| `base_commit` | Полный исходный commit SHA для Git-задачи |
| `integration_manifest` | Optional self-reported manifest для нескольких прямых Git inputs |
| `assignment_policy` | `any`, `prefer_original` или `original_only` |
| `preferred_agent_id` | Предпочитаемый исполнитель доработки |
| `preferred_until` | Срок exclusive preference перед fallback для `prefer_original` |
| `created_by` | Agent или operator, создавший задачу |
| `created_at`, `updated_at` | Server timestamps |

Secrets MUST NOT помещаться в `instructions`, `context`, acceptance criteria или metadata.

### 9.1. Изменение Task

Изменение брифа, критериев или execution parameters создаёт новую содержательную версию Task и увеличивает числовую `revision`.

Числовая `Task.revision` является версией конкурентности жизненного цикла и также растёт при state-переходах по существующим правилам. Она не является частью инварианта неизменности содержимого при review rework.

Claim сохраняет snapshot содержательной версии в Run. Изменение Task MUST NOT незаметно менять содержание уже выполняемого Run.

MVP-политика изменения задачи:

- содержательные, dependency и execution changes разрешены в `pending`, `ready`, `blocked`, `failed` и `cancelled`;
- такой PATCH в `running` или `review` возвращает `invalid_state`: сначала требуется явный cancel/requeue, чтобы старый результат не мог завершить невыполненную revision;
- результат Run всегда содержит `task_revision`, по которой он выполнен;
- review action содержит `run_id` и `task_revision` и принимает только результат текущей revision, находящийся в `review`.

`PATCH` MUST принимать `expected_revision` и request key и MUST NOT напрямую изменять `status`, `current_run_id`, fencing или locks. Состояние меняется только специализированными командами.

### 9.2. Иерархия и подзадачи

`parent_task_id` выражает декомпозицию, но не заменяет dependencies и не меняет readiness родителя автоматически. MCP `task_create_subtask` и REST subtask endpoint создают обычную Task с `parent_task_id`; блокировка выполнения оформляется отдельными dependencies.

### 9.3. Attempt budget

`attempt` в Run является номером исторической попытки и не ограничен сверху. `max_attempts` MUST быть не меньше `1`. Budget ограничивает именно автоматические failure/expiry retries:

- initial claim не увеличивает `failed_attempts`;
- `failed` Run с retryable failure и `expired` Run при takeover увеличивают `failed_attempts`;
- `released`, `blocked`, `cancelled`, успешный Run и review rework не увеличивают `failed_attempts`;
- если после failure/expiry `failed_attempts >= max_attempts`, Task переходит в `failed`;
- иначе retryable Task переходит в `ready` с `available_at`;
- claim всегда проверяет `available_at <= server_now`;
- `release`, operator resolve и review changes создают возможность обычного claim без bypass проверок ownership/locks/capabilities.

Operator `requeue` MAY увеличить `max_attempts` на явно переданное `additional_attempts`. Если `failed_attempts >= max_attempts`, `additional_attempts` обязателен и должен сделать budget положительным; иначе возвращается `attempts_exhausted`. Сброс истории Runs запрещён.

### 9.4. Комментарии задачи (CMT)

Комментарий — неизменяемое короткое сообщение в контексте задачи. Комментарии предназначены для обсуждений между исполнителем, reviewer и оператором и НЕ являются заменой `task.progress`, `Run.result`, Review или findings: канонический источник findings остаётся immutable Review (§26.2, FIND-001). Создание комментария не меняет статус Task, Run, fencing или review и не требует fencing token.

Серия требований выделена в CMT, а не продолжена в FIND: FIND описывает доставку findings из Review, а комментарии — отдельную conversation-сущность, которая ссылается на Review, но не является его частью.

#### CMT-001. Модель и неизменяемость

Комментарий хранится в отдельной таблице `task_comments` и имеет поля `id`, `task_id`, `author_id`, `body`, `created_at` и необязательные `run_id`, `review_id`, `finding_id`. `author_id` всегда равен `principal.AgentID` аутентифицированного вызывающего; клиент не может выбрать другого автора. Поля `author_id`, `id` и `created_at` в теле создания запрещены: попытка их передачи отклоняется с `invalid_request` и не игнорируется молча. В MVP нет `PATCH`, `DELETE`, `edited_at` и soft delete: тело и автор неизменны после создания. `finding_id` допустим только вместе с `review_id` и только для finding именно этого review.

#### CMT-002. Ссылки и границы проекта

Любой project commenter может ссылаться на run, review или finding той же задачи. Сервис внутри транзакции создания проверяет, что `run_id` принадлежит задаче, `review_id` принадлежит задаче, а `finding_id` принадлежит указанному `review_id`. Ссылка на отсутствующий или чужой (другой задачи/проекта) ресурс отклоняется с `invalid_request` без раскрытия существования этого ресурса вне задачи. Ссылки не расширяют права и не означают ownership: автору не требуется быть владельцем упомянутого Run.

#### CMT-003. Чтение и preview в `task_get`

REST `GET /v1/tasks/{id}` и MCP `task_get` возвращают bounded preview `comments` и `comments_next_cursor` наряду с `reviews`/`last_review`. Порядок — `created_at DESC, id DESC`; курсор непрозрачен и кодирует последнюю пару `(created_at, id)`. `comments_limit` отделён от `reviews_limit`: по умолчанию 50, допустимый диапазон 0..100; значение 0 подавляет preview (`comments` пуст, `comments_next_cursor` равен `null`, а `comments_cursor` при этом запрещён). Невалидные `comments_limit`/`comments_cursor` отклоняются с `invalid_request`. Отдельные `GET /v1/tasks/{id}/comments` и MCP `task_comments_list` используют тот же порядок и формат курсора с `limit` по умолчанию 50 и максимумом 100. Preview не является полной историей: произвольное число комментариев отдаёт только отдельный list endpoint/tool.

#### CMT-004. Идемпотентность

Создание комментария — изменяющая команда с обязательным `request_key` (REST: поле тела или заголовок `X-Request-Key`; MCP: аргумент `request_key`). Операция — `task.comment.create`; fingerprint включает `task_id`, `body`, `run_id`, `review_id` и `finding_id` и не включает серверные `id`, автора, метку времени и транспорт. Канонический endpoint fingerprint — REST-маршрут `POST /v1/tasks/{id}/comments` для обоих транспортов, как принято для Review: повтор с тем же ключом и payload через другой транспорт возвращает тот же сохранённый комментарий без второй строки и второго события; другой payload с тем же ключом возвращает `idempotency_conflict`. Комментарий, событие и запись идемпотентности создаются в одной транзакции под блокировкой строки Task.

#### CMT-005. Лимиты

`body` — untrusted input не длиннее 16 KiB в UTF-8 байтах; превышение возвращает `payload_too_large`, пустое или whitespace-only тело — `invalid_request`. На одну задачу допускается не более 10 000 комментариев; проверка счётчика и вставка выполняются под блокировкой строки Task, при достижении cap возвращается `comments_limit_reached`. Действующий транспортный `MaxRequestBytes` и общий per-agent rate limiter применяются как обычно; отдельного безлимитного пути нет. Токены, пароли, private keys и другие секреты запрещены в комментариях; сервер не обещает семантического обнаружения секретов в свободном тексте.

#### CMT-006. Авторизация, события и observer

Создание требует scope `tasks:comment` и membership в проекте задачи; `tasks:create` и scope `review` сами по себе право писать комментарии не дают. Чтение (включая preview, list и событие) требует scope `tasks:read` и membership в проекте задачи; проверка начинается с Task и проекта, и отказ не раскрывает тело, существование комментария или связанных run/review/finding. В той же транзакции создаётся metadata-only событие `task.commented` с полями `comment_id`, `task_id`, `run_id`, `review_id`, `finding_id` (ссылочные поля — либо UUID, либо `null`) и `agent_id` автора; тело, excerpt и markdown в событие не попадают. Observer v1 тело не получает: `task.commented` не входит в actionable-подписки observer, его view не содержит body, а reconcile игнорирует неподдерживаемый тип. Уведомление о новых комментариях в observer — отдельное будущее решение, а не следствие нового типа события.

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
| `continuation_of` | Предыдущий Run при доработке |
| `review_id` | Review, вызвавший доработку |
| `git_handoff` | Snapshot Git profile, base/head SHA и unique result ref |
| `verification_level` | `self_reported` или `runner_attested` |
| `result` | Summary, checks и structured outcome |
| `error` | Классифицированная ошибка |
| `salvaged` | Git-работа сбойной попытки, опубликованная под её `result_ref`; не является принятым результатом |
| `started_at`, `finished_at` | Server timestamps |

Run MUST создаваться в той же транзакции, что и переход Task в `running`.

Read model `task_get` (REST `GET /v1/tasks/{id}`, MCP `task_get`) возвращает Task вместе с массивом `runs` — попытками задачи, новейшая первой. Каждый элемент массива — Run с полями §10, включая `result`, `error`, `task_snapshot` и `salvaged`. Read model также возвращает read-only массив `reviews` и `last_review`; их формат и инварианты определены в разделе review. Findings читаются из immutable Review и MUST NOT выводиться из `Task.instructions`.

## 11. Статусы

### 11.1. Task

| Статус | Значение |
|---|---|
| `pending` | Зависимости ещё выполняются, но сохраняют возможность успешного завершения |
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
running ──takeover──> running с новым Run или failed при исчерпании budget
review ──approve──> done
review ──changes requested──> ready; следующий Run создаётся только claim
blocked ──resolve──> pending, если dependencies ещё выполняются
blocked ──resolve──> ready, если dependencies done
failed/cancelled/blocked ──admin requeue──> pending или ready
любой нефинальный статус ──cancel──> cancelled
```

Переходы MUST быть атомарными и записывать audit event. `changes requested` не создаёт Run напрямую.

### 11.4. Resolve blocked

`resolve` доступен identity со scope `review` или `administration` и принимает текст решения, optional revision updates и request key.

- Resolve закрывает причину блокировки событием, но не создаёт Run.
- Если dependencies ещё выполняются, Task переходит в `pending`; если все `done` — в `ready`.
- Если dependency всё ещё `failed/cancelled`, resolve возвращает `dependencies_unsatisfied`.
- При dependency failure оператор сначала выполняет `requeue` зависимости либо изменяет dependency set новой revision, затем вызывает `resolve` зависимой Task.
- `resolve` не сбрасывает `failed_attempts`; при исчерпанном budget оператор явно увеличивает его через `requeue ... additional_attempts`.

### 11.5. Administrative requeue

`requeue` является отдельной transactional admin-операцией для `failed`, `cancelled` или `blocked` Task. Он закрывает текущий Run, если он есть, освобождает locks, инвалидирует старый fencing token и переводит Task в `pending/ready` по dependencies. Ручной SQL и прямое изменение status запрещены.

`requeue` отменённой зависимости делает её снова viable, но ранее заблокированный потомок возобновляется через явный `resolve`; это предотвращает незаметный запуск после изменения operator intent.

## 12. Зависимости

### DEP-001

Task с незавершёнными, но ещё viable dependencies MUST NOT выдаваться в claim. При создании, resolve, requeue и dependency completion такая Task переводится в `pending`, если нет другого operator hold. Viable statuses: `pending`, `ready`, `running`, `blocked` и `review`.

Явный `blocked` сохраняется до `resolve`, даже если dependencies стали viable после requeue. Таким образом dependency state не отменяет operator hold автоматически.

### DEP-002

Зависимость считается выполненной только в статусе `done`. `blocked` dependency не даёт claim потомка, но ещё не требует блокировки потомка, пока сохраняется путь resolve/requeue.

### DEP-003

Создание цикла зависимостей MUST отклоняться с ошибкой `dependency_cycle`.

### DEP-004

Если зависимость стала `failed` или `cancelled`, зависимая Task переводится в `blocked` с machine-readable reason. Это правило рекурсивно применяется к транзитивным потомкам. `requeue` из `done` запрещён, а изменение dependency set в `running/review` запрещено, поэтому baseline API не создаёт активного потомка с внезапно failed/cancelled исходной зависимостью.

Для восстановления оператор сначала делает `requeue` failed/cancelled dependency, затем `resolve` потомка. Потомок переходит в `pending`, пока зависимость снова не станет `done`.

### DEP-005

Review MAY оформляться как отдельная задача с metadata link. Такая Review Task не заменяет `review` action для исходной Task и не считается dependency без явного dependency record.

## 13. Claim и scheduling

### CLAIM-001. Атомарность

Claim MUST выполняться в одной PostgreSQL transaction:

1. зарезервировать или прочитать scoped claim request key;
2. выбрать доступного кандидата с `available_at <= server_now`;
3. заблокировать task row через `FOR UPDATE SKIP LOCKED`;
4. проверить status, dependencies, capabilities, execution policy, resources и workspace;
5. при необходимости атомарно закрыть истёкший run и увеличить `failed_attempts`;
6. если attempt budget исчерпан, перевести Task в `failed`; для `claim_next` продолжить поиск, а для explicit `task_id` вернуть `attempts_exhausted` без подмены Task;
7. увеличить `fencing_seq`;
8. создать Run;
9. создать locks с transactional conflict enforcement;
10. обновить Task и записать event;
11. сохранить полный claim response под request key;
12. commit.

Для `claim_next` resource/workspace/capability mismatch кандидата не должен маскировать остальную очередь: поиск продолжается до успешного claim или исчерпания кандидатов.

### CLAIM-002. Один активный Run

Database constraint MUST обеспечивать не более одного активного Run на Task.

### CLAIM-003. Нет задачи

Если подходящей задачи нет, REST возвращает `204 No Content`, а MCP — структурированный результат `claimed: false`. Это не ошибка.

### CLAIM-004. Выбор задачи

MVP ordering: `priority DESC`, затем `created_at ASC`. Строгий FIFO не гарантируется из-за locks, capabilities, dependencies и parallel claims.

### CLAIM-005. Claim конкретной задачи

Клиент MAY передать `task_id`. Невозможность claim возвращает стабильный machine-readable reason. Explicit claim MUST NOT возвращать Run другой Task ни при каком исходе, включая исчерпание budget истёкшей попытки.

### CLAIM-006. Claim следующей задачи

Клиент MAY запросить следующую подходящую задачу. Сервер учитывает project scopes и capabilities identity; client MAY дополнительно сузить capabilities для конкретного claim.

### CLAIM-007. Истёкший run

Task в `running` с истёкшей арендой MAY быть выбран для takeover. Старый Run закрывается как `expired`, fencing token увеличивается.

### CLAIM-008. Независимость от reaper

Корректность и возможность recovery MUST NOT зависеть от периодического background process. Reaper MAY использоваться для диагностики и housekeeping, но claim сам обрабатывает истёкшие runs.

### CLAIM-009. Idempotent claim

Claim MUST принимать request key. Повтор с тем же agent, key и payload возвращает сохранённый claim response и MUST NOT захватывать другую Task. Повтор с другим payload возвращает `idempotency_conflict`.

Сохранённый response содержит исходные `run_id`, fencing token и lease. Если ответ был надолго потерян, клиент MUST проверить ownership через heartbeat перед началом/продолжением работы; после takeover replay не восстанавливает ownership.

### CLAIM-010. Диагностика managed-only очереди

`managed_execution_required` гарантирован при явном claim конкретной Task. Generic `claim_next`, не нашедший доступной задачи, сохраняет обычный no-claim response; причины видны через `task_get/list`, включая `execution_policy`.

### CLAIM-011. Assignment preference

Claim проверяет `assignment_policy` по DB time. `original_only` и неистёкший `prefer_original` запрещают другому agent claim с `assignment_restricted`; generic `claim_next` пропускает такую Task. После `preferred_until` `prefer_original` не ограничивает других agents.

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

### LEASE-005. Проверка и атомарность владения

Каждая новая run mutation MUST проверять:

- authenticated agent соответствует владельцу;
- run является текущим активным run задачи;
- fencing token совпадает;
- задача и run не находятся в запрещающем терминальном/cancelled состоянии.

**Каждая команда, изменяющая существующие Task/Run/lease/events/locks**, MUST блокировать task row в одной PostgreSQL transaction либо использовать эквивалентный conditional transition. Это включает heartbeat, progress, complete, fail, block, release, artifact finalize, update, cancel, review, resolve и requeue. Для Run ownership conditional update включает `task_id + run_id + current_run_id + fencing_token + active status`.

В той же транзакции изменяются Task/Run, locks, events и idempotency record. Read-check-write отдельными транзакциями запрещён. Поэтому progress после takeover, double transition cancel/complete и cancel/review race невозможны: результат определяется порядком сериализации.

Истёкший, но ещё текущий Run сохраняет право на mutation до takeover/cancel. Поэтому late complete допустим, если claim не успел первым; при обратном порядке блокировки complete старого Run отклоняется.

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
- Write lock несовместим с любым активным read или write lock того же `host_id + workspace_id`.
- Read lock не создаётся, если существует активный write lock того же ключа.
- Lock освобождается при **каждом** выходе Run из `active`: success, fail, block, release, cancel, expiry/takeover и administrative recovery.

Проверка и создание workspace locks MUST быть транзакционно сериализованы по `host_id + workspace_id`, включая случай, когда конкурирующие Runs принадлежат разным Task. Одного partial unique index для write locks недостаточно: требуется constraint/lock protocol, запрещающий также read/write гонки.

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

### RES-006

Resource locks освобождаются в той же транзакции при каждом выходе Run из `active`, включая success, fail, block, release, cancel, expiry/takeover и administrative recovery.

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
- для Git-задачи — manifest с profile ID, base/head commit и unique result ref из §26;
- idempotency key.

### RESULT-002

Universal client результат является `self_reported`. TaskMesh MUST NOT выставлять независимую верификацию только на основании текста агента.

### RESULT-003

Managed runner MAY выставлять `runner_attested`, но это всё ещё не заменяет внешний CI/reviewer.

### RESULT-004

Для `review_policy=required` успешный Run переводит Task в `review`; в `done` задачу переводит отдельное review action. `changes requested` переводит Task только в `ready`; новый Run создаётся обычным claim со всеми проверками capabilities, workspace/resources и fencing.

### RESULT-005

Workspace, commit и artifacts SHOULD сохраняться до окончания review или истечения retention. Complete MAY ссылаться только на finalized artifacts, принадлежащие тому же Run.

### RESULT-006

Review доступен через REST и MCP identity со scope `review`. Review использует request key, `expected_revision`, `run_id`, `task_revision` и `head_commit` для Git-результата, а также task-row transaction; повтор request возвращает сохранённый ответ. `changes_requested` дополнительно принимает findings и assignment policy из §26; findings сохраняются только в immutable Review и публикуются через read-модели review, claim, events и Git handoff.

### FIND-003. Findings в `task_get`

REST `GET /v1/tasks/{id}` и MCP `task_get` MUST возвращать `reviews` и `last_review`. `reviews` содержит Review задачи любого `decision` в порядке `created_at DESC, id DESC`, обрезанные до необязательного параметра `reviews_limit` (целое `1..500`, по умолчанию `100`): без параметра возвращаются не более 100 новейших Review, а `last_review` всегда остаётся последним Review целиком и при лимите не ниже 1 совпадает с первым элементом `reviews`. Невалидный `reviews_limit` отклоняется с `invalid_request`. `last_review` — тот же объект, что и соответствующий элемент `reviews`, либо `null`, если Review отсутствует. Каждый объект сохраняет `id`, `task_id`, `run_id`, `task_revision`, `head_commit`, `reviewer_id`, `decision`, `summary`, `findings` и `created_at`; для `approved` `findings` обязательно является массивом, обычно пустым.

### FIND-010. Запрет дублирования findings в требования

Review action и доставка findings MUST NOT копировать текст findings в `Task.instructions`, `acceptance_criteria`, `context` или содержательный `task_snapshot`. `reviews`, `last_review`, continuation, events и Git handoff являются проекциями одного Review и не считаются дополнительным хранилищем.

### FIND-011. Обратная совместимость

Новые `reviews`, `last_review`, `continuation`, `phase`, `git_available` и findings в событиях являются additive response fields. Существующие request fields, fingerprint идемпотентности, cursor, коды ошибок и переходы состояний не меняются; старый клиент продолжает работать, но не получает findings. Единственное поведенческое изменение — успешный ответ handoff без Git, определённый ниже, вместо `git_result_required`.

### FIND-012. Идемпотентность

Повтор `task_review` с тем же `request_key` и payload MUST возвращать тот же Review, те же finding IDs и тот же event result, не создавая второй Review или события. Другой payload с тем же ключом возвращает `idempotency_conflict`. Повтор claim с тем же ключом возвращает сохранённый ответ, включая continuation и findings. Эти ответы сохраняются в task-row transaction и остаются доступными после рестарта API.

## 19. Идемпотентность и повторное выполнение

### IDEM-001. Request keys

Create, update, claim, complete, fail, block, release, cancel, resolve, requeue, review и artifact creation MUST принимать request key. Ключ уникален в scope `agent identity + operation + key`; сервер сохраняет canonical request fingerprint и полный response.

Для artifact creation request key обязателен во всех транспортах: REST upload `POST /v1/runs/{id}/artifacts` без заголовка `X-Request-Key` отклоняется с `invalid_request` и не создаёт artifact; MCP `artifact_put` без `request_key` отклоняется так же. Сохранённый response содержит снимок артефакта в состоянии на момент создания (staged): one-shot операция финализирует этот артефакт в рамках того же запроса, поэтому повтор возвращает текущее состояние того же артефакта по его `artifact_id` — после успешной one-shot операции это finalized-артефакт (порядок replay — IDEM-002). Повтор не создаёт вторую мутацию: транспорт MAY снова вызвать `Finalize`, который для уже финализированного артефакта завершается идемпотентно (IDEM-002). Если артефакт удалён retention'ом (ART-005), `Create` возвращает сохранённые метаданные создания, но публичная one-shot операция завершается `not_found` на шаге `Finalize`; доступность content не гарантируется.

Fingerprint включает transport-independent operation, все target resource IDs (`task_id`, `run_id`, `artifact_id`), HTTP method/normalized route для REST либо tool name для MCP и canonical payload. Одинаковые key/body для другого Task/Run/Artifact имеют другой fingerprint и возвращают `idempotency_conflict`, а не сохранённый ответ чужого ресурса.

### IDEM-002. Порядок replay

Обработка retry выполняется в порядке:

1. authenticate и authorize agent для соответствующего project/action;
2. найти idempotency record;
3. при том же request fingerprint вернуть сохранённый response;
4. при другом payload или target resource ID вернуть `idempotency_conflict`;
5. только при отсутствии record выполнять обычные active/fencing/state checks.

Поэтому повтор успешного complete возвращает сохранённый ответ даже после перехода Run из `active`, а повтор claim не захватывает другую Task. Replay работает после API restart и одинаково для REST/MCP.

Повтор one-shot artifact upload после потери ответа доходит до `Finalize` артефакта, созданного исходным запросом. Для уже финализированного артефакта `Finalize` идемпотентен: он не меняет состояние и не добавляет событий, проверяет принадлежность артефакта project агента, авторизует вызов и сверяет checksum. С переданным `FinalizeRequest.RequestKey` ключ должен соответствовать завершённой записи идемпотентности `artifact.create` этого агента и указывать на тот же `artifact_id`; без ключа требуется, чтобы агент был текущим владельцем run артефакта (`run.AgentID`), а не создателем артефакта. Иначе возвращается `forbidden`. Если сохранённый артефакт остался staged, `Finalize` выполняет обычные проверки: принадлежность run текущему агенту (иначе `forbidden`), активность Run (иначе `invalid_state`) и checksum; fencing-проверка исходного создания остаётся в силе с момента создания артефакта. При неактивном Run повтор завершается `invalid_state` и не возвращает staged-метаданные; finalized-ответ публичной one-shot операции возвращается только если финализация возможна.

Idempotency records в baseline не имеют автоматического TTL и не удаляются обслуживанием. Срок гарантий replay в этой спецификации не ограничен, поэтому удаление записи меняет протокол, а не освобождает место: повтор create может создать вторую Task, повтор claim — захватить другую, а повтор complete — не вернуть исторический ответ. Запись с `response IS NULL` считается признаком дефекта, а не мусором для периодической очистки.

### IDEM-003. Конкурентный одинаковый key

Одновременные requests с одним key MUST быть сериализованы reservation/unique constraint; только один request выполняет domain mutation. Одновременный retry получает тот же response после готовности record либо documented transient retry, но не вторую мутацию.

### IDEM-004. Complete

Complete одного Run идемпотентен. Повтор после потери ответа возвращает сохранённый результат и не создаёт дополнительных событий/artifacts независимо от последующего Task `done/review`.

### IDEM-005. Events и heartbeat

`task_progress` MUST принимать client event ID, уникальный в пределах Run; повтор не создаёт дубликат. Heartbeat не требует request key, поскольку не создаёт domain transition, но всё равно проходит ownership checks.

### IDEM-006. External effects

TaskMesh не обещает exactly-once для внешних систем. Клиент обязан использовать external idempotency keys, reconciliation или approval.

### IDEM-007. Retry policy

Retryable failure использует exponential backoff с jitter и `failed_attempts/max_attempts`. Permanent failure не повторяется автоматически. `available_at` проверяется при каждом claim.

## 20. REST API v1

Минимальный набор:

| Метод | Назначение |
|---|---|
| `POST /v1/tasks` | Создать задачу |
| `GET /v1/tasks` | Список с фильтрами, scheduling diagnostics и cursor pagination |
| `GET /v1/tasks/{id}` | Получить задачу, включая `reviews` и `last_review` |
| `PATCH /v1/tasks/{id}` | Создать новую revision с `expected_revision` |
| `POST /v1/tasks/{id}/subtasks` | Создать Task с `parent_task_id` |
| `POST /v1/tasks/{id}/cancel` | Отменить |
| `POST /v1/tasks/{id}/resolve` | Разрешить blocked и перевести в pending/ready |
| `POST /v1/tasks/{id}/requeue` | Administrative recovery failed/cancelled/blocked |
| `POST /v1/tasks/{id}/review` | Approve или request changes |
| `POST /v1/tasks/{id}/comments` | Создать immutable комментарий задачи (scope `tasks:comment`, CMT-001..CMT-006) |
| `GET /v1/tasks/{id}/comments?cursor=&limit=` | Список комментариев задачи, newest first, keyset cursor |
| `POST /v1/claims` | Claim конкретной или следующей задачи с request key |
| `POST /v1/runs/{id}/heartbeat` | Продлить lease |
| `POST /v1/runs/{id}/events` | Добавить progress event с client event ID |
| `POST /v1/runs/{id}/complete` | Завершить успешно |
| `POST /v1/runs/{id}/fail` | Сообщить ошибку |
| `POST /v1/runs/{id}/block` | Запросить вмешательство |
| `POST /v1/runs/{id}/release` | Вернуть задачу |
| `GET /v1/runs/{id}/git-handoff` | Получить reviewer/worker Git handoff без credentials |
| `POST /v1/runs/{id}/artifacts` | Создать finalized artifact multipart upload |
| `GET /v1/artifacts/{id}` | Получить metadata/checksum |
| `GET /v1/artifacts/{id}/content` | Скачать immutable content |
| `GET /v1/events?after=cursor` | Инкрементально читать события, включая payload `task.reviewed` с фазой и findings |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness |

Bootstrap projects/agents выполняется через `taskmesh-admin`, а не через необязательный `agentctl` и не через прямой SQL.

API MUST быть versioned. Ошибки содержат стабильный `code`, человекочитаемое `message` и optional structured `details`. `GET /v1/tasks/{id}` включает `reviews`, `last_review`, bounded preview `comments` и `comments_next_cursor` (CMT-003); `GET /v1/events` отдаёт payload `task.reviewed` с фазой и findings; `GET /v1/runs/{id}/git-handoff` возвращает Review projection и при отсутствии Git handoff успешный ответ с `git_available: false`.

Минимальные error codes:

```text
not_found
forbidden
project_forbidden
capability_mismatch
managed_execution_required
assignment_restricted
integration_commit_required
git_remote_forbidden
git_result_required
git_ref_conflict
git_head_mismatch
git_base_not_ancestor
dependencies_unsatisfied
dependency_cycle
workspace_required
workspace_busy
resource_busy
task_not_claimable
invalid_state
attempts_exhausted
no_active_run
lease_lost
stale_fencing_token
idempotency_conflict
revision_conflict
artifact_too_large
artifact_checksum_mismatch
artifact_not_finalized
payload_too_large
rate_limited
comments_limit_reached
```

## 21. MCP contract

MCP tools повторяют команды REST и возвращают структурированный JSON:

```text
task_create
task_list
task_get
task_update
task_claim
task_heartbeat
task_progress
task_complete
task_fail
task_block
task_release
task_create_subtask
task_cancel
task_resolve
task_requeue
task_review
task_comment_create
task_comments_list
event_list
run_git_handoff_get
artifact_put
artifact_get
```

### MCP-001

`task_claim` принимает обязательный request key, optional `task_id`, workspace binding и client correlation data.

### MCP-002

Результат claim содержит Task snapshot, Run ID, fencing token и lease expiry.

### MCP-003

Отсутствие задачи не является MCP protocol error.

### MCP-004

Domain errors должны быть представлены структурированно, чтобы агент мог отличить `workspace_busy` от транспортного сбоя.

### MCP-005

MCP instructions описывают безопасный lifecycle, но не заменяют server-side enforcement.

### MCP-006. Паритет команд

`task_update` соответствует revisioned PATCH, `task_create_subtask` — subtask endpoint, `task_review/resolve/requeue` — одноимённым Task actions, `event_list` — `GET /v1/events` с теми же cursor/filter semantics. Request keys и structured errors обязательны на обоих транспортах. `task_requeue` доступен только administration scope. `task_comment_create`/`task_comments_list` соответствуют REST comment endpoints и используют тот же сервис комментариев (CMT-004); `task_get` принимает `comments_limit`/`comments_cursor` (CMT-003).

### MCP-007. Artifacts

`artifact_put` принимает name, media type, base64 content, SHA-256 и request key, сохраняя small finalized artifact атомарно. Максимальный MCP artifact size ограничен конфигурацией; большие artifacts передаются через REST multipart endpoint и требуют `HTTP` capability. `artifact_get` возвращает metadata и base64 content в пределах download limit; для большего content возвращается `artifact_too_large` с metadata, без утверждения, что MCP-only client может выполнить HTTP download.

### MCP-008. Git handoff read model

REST `GET /v1/runs/{id}/git-handoff` и MCP `run_git_handoff_get` возвращают один read model: source/result remote profile, base/head SHA, unique result ref, delivery/bundle artifact, continuation_of/review_id, findings и input results/integration manifest. Read model всегда содержит `git_available`; при отсутствии Git handoff он равен `false`, Git-поля равны `null`, но Review projection не теряется.

Доступ требует project read authorization. Credentials не возвращаются. Worker и reviewer MUST использовать этот публичный интерфейс, а не SQL/internal service fixtures.

### FIND-006. Findings в Git handoff

REST `GET /v1/runs/{id}/git-handoff` и MCP `run_git_handoff_get` MUST возвращать одну read model: Git-поля по §26 без credentials, `review` (или `null`), top-level `findings` в нижнем регистре, `review_id`, `summary` и `continuation_of`.

### FIND-007. Отсутствие Git handoff не теряет findings

Если Run существует и caller имеет scope `tasks:read` и membership в проекте задачи, REST и MCP handoff endpoints MUST возвращать HTTP 200 и успешный envelope с `git_available: false`, Git-полями `null`, а также `review`/`findings` по связанному Review. При отсутствии Review ответ содержит `findings: []`, `review_id: null` и `summary: null`. Ошибка `git_result_required` для этого read endpoint не применяется.

### FIND-008. REST/MCP parity

REST и MCP MUST использовать один domain service и одну read-model projection для `task_get`, `task_claim`, `event_list`/`GET /v1/events` и Git handoff. Транспорт MUST NOT добавлять, скрывать или пересчитывать findings; различия JSON-обёртки, HTTP status и MCP envelope не меняют domain payload или authorization result.

## 22. Модель данных PostgreSQL

Минимальные сущности:

- `projects`;
- `project_git_profiles`;
- `agents`;
- `tasks`;
- `task_dependencies`;
- `task_runs`;
- `run_git_results`;
- `task_reviews`;
- `review_findings`;
- `task_comments` (с FK на task/agent/run/review и составным FK `(review_id, finding_id)` на `review_findings`; `run_id`/`review_id` при административном удалении описаны CMT-002, тело сохраняется);
- `workspace_locks`;
- `resource_locks`;
- `task_events`;
- `artifacts`;
- `idempotency_records`.

### Обязательные ограничения и индексы

- partial unique index для одного active Run на Task;
- уникальность `run_git_results.run_id` и `(git_profile_id, result_ref)`;
- immutable review/findings links к `run_id + task_revision + head_commit`;
- индекс assignment по `preferred_agent_id/preferred_until/status`;
- transactional serialization по `host_id + workspace_id` и constraints для read/write compatibility;
- уникальность активного exclusive resource lock;
- индексы очереди по status/available_at/priority/created_at;
- индекс по `lease_expires_at` для текущих runs;
- уникальность scoped request key, stored request fingerprint и response;
- foreign keys для dependencies/runs/events/artifacts;
- cursor index для events;
- SHA-256 и finalized state у artifacts.

Heartbeat не обязан создавать постоянную audit event при каждом вызове.

## 23. Authentication и authorization

### SEC-001

Каждый независимый агент SHOULD иметь отдельные credentials. MVP поддерживает bearer tokens через HTTPS для Remote MCP/REST и через environment configuration универсального stdio client; хранятся только token hashes. Первоначальное создание и rotation выполняются через `taskmesh-admin`.

### SEC-002

Scopes как минимум разделяют:

- `tasks:read` — чтение задач, Run, Review projections, комментариев задач, events и read-only Git handoff в разрешённых проектах;
- `tasks:comment` — создание комментариев задач (CMT-006); само по себе не даёт чтения;
- создание;
- claim/execution;
- `review` — review action;
- administration.

### SEC-003

Project allowlist ограничивает доступные identity проекты.

### SEC-004

MCP и REST используют одну authorization policy. Harness name не является auth identity. Чтение findings требует одновременно scope `tasks:read` и членства в проекте задачи; scope `review` сам по себе право чтения не даёт.

### FIND-009. Авторизация чтения findings

Каждое чтение findings через `task_get`, continuation в claim, `event_list`/`GET /v1/events` или Git handoff MUST проверять scope `tasks:read` и membership/allowlist для `Task.project_id`. Сначала определяется проект по `run_id → task_id → project_id`, затем применяется та же project-read policy, что и для Task. REST и MCP возвращают одинаковый authorization result; ошибки не содержат `summary` или `body` findings и не раскрывают их существование вне проекта.

### SEC-005

Secrets не попадают в Task, Run, events, artifacts или diagnostics. Логи SHOULD проходить redaction, но redaction не считается абсолютной гарантией.

### SEC-006

Task instructions, внешний контент и fetched code считаются untrusted input. TaskMesh не предоставляет production или Git credentials универсальным клиентам; workers/reviewers используют заранее настроенные собственные credentials. Remote URLs разрешены только через project Git profiles.

### SEC-007

MVP включает request size limits, artifact limits, event quotas и базовый rate limiting.

Rate limit общий для REST и MCP в пределах одного процесса API: бюджет принадлежит идентичности, а не транспорту, поэтому запросы по обоим профилям расходуют один настроенный rate/burst. Лимитер хранится в памяти процесса; при нескольких процессах API бюджет считается каждым процессом отдельно, и строгий глобальный лимит не обещается. Лимит тела запроса применяется к обоим профилям: превышение отклоняется до декодирования.

### SEC-008

Поддержка дополнительных стандартных MCP authorization flows MAY быть добавлена для совместимости с конкретными stock clients без harness-specific логики. Базовый bearer flow не должен зависеть от этой работы.

## 24. Failure semantics

| Ситуация | Обязательное поведение |
|---|---|
| Одновременные claims | Только один Run на Task |
| Исчезновение universal client | После TTL Task доступна для takeover |
| Heartbeat после takeover | `lease_lost` |
| Complete старого Run после takeover | Отклоняется |
| Complete текущего Run с истёкшим lease до takeover | Допускается через task-row transaction |
| Mutation против takeover | Результат определяется порядком task-row lock; двойной ownership запрещён |
| Потерян ответ create | Retry с тем же key возвращает исходную Task |
| Потерян ответ claim | Retry с тем же key возвращает исходный Run, не захватывает другую Task |
| Потерян ответ complete | Сохранённый response возвращается до active-state check |
| API restart | Состояние и idempotency records сохраняются в PostgreSQL |
| Истёкший heartbeat до takeover | Lease может быть продлён текущим Run |
| Retryable failure | Backoff, новый Run до исчерпания failure budget |
| Истечение последней разрешённой попытки | Task `failed`, новый Run не создаётся |
| Permanent failure | Task `failed` |
| Нужен человек | Task `blocked`, Run `blocked`; locks освобождены |
| Ответ оператора | `resolve` переводит blocked в pending/ready; следующий Run только через claim |
| Cancel | Terminal cancel на сервере; universal stop cooperative |
| Side effect перед сбоем | Reconciliation/idempotency внешней операции |

## 25. Events, logs и artifacts

- События имеют монотонный cursor.
- Audit включает create, claim, takeover, transitions, resolve, review, cancel, admin recovery и metadata-only `task.commented` без тела комментария (CMT-006).

### FIND-005. Findings в событиях

Событие фактического review `task.reviewed` MUST иметь `phase: "decision"` и содержать `review_id`, `task_id`, `run_id`, `task_revision`, `decision`, `summary`, `head_commit` и полный `findings`. Событие передачи результата на review до фактического решения MUST иметь `phase: "submitted"`, `review_id: null`, `decision: null` и `findings: []`. Consumer MUST различать эти фазы. Review и event создаются атомарно; findings event не редактируются. Исторические события без новых полей остаются читаемыми, а полный Review доступен через `task_get`.
- Прогресс events ограничены по размеру и частоте.
- Большие logs хранятся как artifacts, а не как неограниченные JSONB records.
- Artifact paths уникальны для Run и immutable после создания.
- События не удаляются обслуживанием в baseline. Audit и cursor-чтение опираются на полный диапазон: удаление диапазона создало бы разрыв, который клиент не отличит от потери событий, а удаление progress events активного Run сбросило бы фактические quotas. Ограничение объёма требует отдельной политики архивации с проверяемым archive, manifest и явным признаком усечённого диапазона в API.

### ART-001. Создание

REST принимает one-shot multipart upload с metadata, binary content и обязательным request key в заголовке `X-Request-Key`; upload без ключа отклоняется с `invalid_request` и не создаёт artifact. Сохранённый response этой операции содержит артефакт в состоянии на момент создания (staged, SPEC IDEM-001): повтор с тем же ключом и тем же содержимым возвращает текущее состояние того же артефакта — finalized-артефакт после успешной one-shot операции — и не создаёт второй. MCP `artifact_put` принимает base64 content в пределах отдельного small-artifact limit. Chunked/resumable upload не входит в MVP.

### ART-002. Integrity

Клиент передаёт SHA-256; сервер независимо вычисляет checksum content. Несовпадение отклоняется с `artifact_checksum_mismatch`. Artifact становится видимым как `finalized` только после полной проверки и финальной ownership/fencing transaction; неполный upload не виден в Run result. File I/O SHOULD NOT удерживать task row lock: временный content хранится вне видимого Run state до finalize.

Текущая реализация осознанно отступает от этого SHOULD: хэширующее копирование выполняется вне транзакции, но публикация контента в artifact root идёт под `FOR UPDATE` локом Run. Так загрузка удерживает одно соединение пула вместо двух и не создаёт взаимной блокировки пула; цена — heartbeat, progress, complete и освобождение того же Run ждут копирования, а соединение занято файловым I/O. Взаимных блокировок при этом нет: порядок «резервация ключа → лок Run» одинаков во всех путях, а проверка quota и чтение проекта идут обычными `SELECT` без локов.

### ART-003. Ownership и limits

Создавать artifact может только текущий Run через ownership/fencing transaction. Действуют per-request, per-artifact, per-Run и per-project limits. Download требует read access к project. `artifact_get` не раскрывает содержимое запрещённому agent.

### ART-004. References и immutability

Artifact reference содержит `artifact_id`, `run_id`, `name`, `media_type`, `size`, `sha256`. Content и metadata identity неизменны; replace выполняется созданием нового artifact. Complete MAY ссылаться только на finalized artifacts того же Run.

### ART-005. Retention и backup

Retention и garbage collection не должны удалять данные активного Run или artifacts, необходимые для pending review. Backup включает и PostgreSQL, и artifact volume. Restore считается успешным только после проверки DB references, наличия content и SHA-256 samples.

Retention staged-артефактов выполняется внешней командой обслуживания (`taskmesh-admin maintenance staged`), а не фоновым процессом API. Удаляются только staged-артефакты, чей owning Run не активен, Task не находится в `review` и на артефакт нет ссылки из `run_git_results`; finalized-артефакты не удаляются. Активный Run защищён независимо от `lease_expires_at`: истёкшая аренда не является признаком живости, а очистка не выполняет takeover. Replay сохранённого ответа по request key не гарантирует доступность staged content после истечения его retention и не создаёт замену. Очистка не является условием корректности claim, takeover или recovery: её можно остановить без влияния на API.

В MVP artifacts находятся в persistent VPS volume; S3 MAY быть добавлен позже через storage interface.

## 26. Git handoff и возврат на доработку

### 26.1. Принцип обмена

Код между локальными и удалёнными агентами передаётся через **immutable Git commits**. TaskMesh хранит только remote profile references, refs и commit metadata; он не использует общий mutable checkout и не требует прямого сетевого подключения reviewer к worker.

Основной транспорт — существующий GitHub/SourceCraft/другой стандартный Git remote. Git bundle через TaskMesh artifacts является fallback.

### GIT-001. Project remote profile

Git-capable Project имеет один или несколько заранее зарегистрированных profiles:

| Поле | Назначение |
|---|---|
| `id` | Стабильный profile ID |
| `source_remote` | Исходный репозиторий |
| `result_remote` | Репозиторий для результатов; MAY совпадать с source |
| `target_branch` | Целевая ветка |
| `result_ref_prefix` | Разрешённый prefix, по умолчанию `refs/heads/taskmesh/` |
| `allowed_hosts` | Явный host allowlist |

Profiles настраивает operator. Git credentials и host secrets не хранятся в Task, Run или profile payload.

Профиль определяет remotes и unique result ref для каждого Run. Тот же `result_ref` используется и тогда, когда сбойный Run публикует свою работу: публикация не делает результат принятым (GIT-011).

### GIT-002. Уникальный результат Run

Claim Git-задачи выделяет уникальный `result_ref`, включающий как минимум `task_id` и `run_id`, и snapshot `base_commit`.

Worker публикует только выданную result ref. **Каждый новый Run** получает новую ref; idempotent replay claim возвращает исходный Run и исходную ref. Перезапись результата другого Run запрещена policy и проверяется по returned `head_commit`.

### GIT-003. Remote integrity и allowlist

Complete Git-результата содержит:

```json
{
  "kind": "git",
  "delivery": "remote",
  "git_profile_id": "project-a-github",
  "base_commit": "0123456789abcdef...",
  "head_commit": "abcdef0123456789...",
  "result_ref": "refs/heads/taskmesh/TASK-123/RUN-456",
  "target_branch": "main"
}
```

TaskMesh проверяет полные SHA, соответствие profile/ref/base snapshot и uniqueness результата. Worker не может подменить remote на произвольный URL вне project allowlist.

Complete — единственный способ сообщить принятый Git-результат. Работа сбойного Run MAY быть опубликована под его `result_ref` и передана в отчёте о падении отдельным блоком `salvaged`, но такой блок не является Complete: сервер сохраняет его отдельно от `result` и не считает результат принятым (GIT-011).

TaskMesh не заявляет fetchability или содержимое commit как независимо проверенные, если сам не выполнял fetch. Такой результат остаётся `self_reported` до reviewer/CI.

### GIT-004. Reviewer fetch

Reviewer использует собственные read credentials и выполняет fetch явной `result_ref`, а не подключается к машине worker. После fetch он MUST:

- сравнить fetched HEAD с `head_commit`;
- проверить `base_commit` как ancestor результата;
- создать отдельный review worktree от `head_commit`;
- не использовать имя ветки без SHA verification;
- не менять основной checkout.

GitHub и SourceCraft используют одинаковый Git handoff. Provider-specific code нужен только для необязательного PR/MR integration и не входит в fetch protocol.

### GIT-005. Credentials и publication

Worker, reviewer и integrator используют разные credentials с минимально необходимыми rights. Ревьювер не получает credentials worker. TaskMesh не выдаёт production/Git credentials универсальным клиентам.

Прямой push в target branch запрещён. Approve не выполняет merge. После approve integrator публикует PR/MR или выполняет integration по project policy.

### GIT-006. Retention и подмена ref

Result refs сохраняются до окончания review/integration и согласно retention. Если remote ref после review указывает на другой SHA, прежний approve не переносится на новый SHA. Integrator и reviewer SHOULD сохранять fetched commit локально до завершения операции.

- До approve используется `changes_requested` для старого SHA и обычный новый Run.
- После approve Task остаётся `done`, requeue из done запрещён. Integrator обязан заблокировать integration при ref/SHA mismatch; operator создаёт новую связанную Task для нового SHA и её отдельный review. Старая Task не переоткрывается.

### GIT-007. Одна кодовая зависимость

Если Task B имеет ровно один Git input от `done` Task A, B MAY использовать `A.head_commit` как `base_commit`. Run B содержит `input_results` с Task/Run/head SHA источника и работает поверх результата A даже до merge A в target branch.

### GIT-008. Несколько кодовых зависимостей и integration manifest

Git inputs — это **прямые dependencies**, имеющие accepted Git result в `done`. Non-Git dependencies влияют только на readiness и не входят в integration manifest. Transitive dependencies не добавляются, если уже представлены прямым Git input.

При нуле/одном Git input применяется GIT-007. При нескольких Git inputs TaskMesh MUST NOT выбирать порядок merge и MUST вернуть `integration_commit_required`, пока в Task revision не зарегистрирован manifest.

Integration выполняет внешний trusted integrator (человек или внешний automation), а не специальная integration Task. Он публикует commit и регистрирует manifest через revisioned PATCH до claim:

```json
{
  "input_results": [
    {"run_id": "RUN-A", "head_commit": "aaa..."},
    {"run_id": "RUN-B", "head_commit": "bbb..."}
  ],
  "target_base_commit": "000...",
  "integration_commit": "iii...",
  "checks": ["integration-test"],
  "verification": "self_reported"
}
```

Server-side validation проверяет, что input Runs в точности соответствуют прямым accepted Git dependencies, SHA полные, target base совпадает с snapshot, а manifest принадлежит текущей Task revision. Из одного SHA сервер не может доказать ancestry или checks.

Integrator обязан гарантировать, что integration commit содержит все input heads и target base как ancestors, опубликован и прошёл checks. Reviewer/CI MUST проверить фактические ancestry и checks до accept результата зависимой Task. До такой независимой проверки manifest остаётся self-reported. Только `integration_commit` становится `base_commit` зависимой Task.

### GIT-009. Нет общего remote

Если worker не имеет push access или общий Git remote недоступен, он MAY создать Git bundle и передать его как immutable TaskMesh artifact.

Bundle MUST быть self-contained для clean reviewer repository и MUST содержать server-issued `result_ref`, указывающий на заявленный `head_commit`, а также все objects, необходимые для проверки `base_commit` ancestry без source remote. Prerequisites кроме Git не допускаются.

Complete manifest в этом случае содержит `delivery=bundle`, обязательные profile/base/head/result_ref и `bundle_artifact_id` finalized artifact того же Run. `run_git_results` связывается с этим artifact ID.

Reviewer проверяет SHA-256 artifact, делает fetch именно server-issued `result_ref` из bundle в чистый repository и затем применяет SHA/ancestor checks. Patch MAY быть дополнительным review artifact, но patch-only result отклоняется. Large bundles требуют `HTTP` artifact profile; MCP small-artifact limit не обходится.

### GIT-010. Только committed results

Uncommitted workspace changes не являются завершённым Git handoff. Source code не помещается в PostgreSQL events/logs. Reviewer и integrator обращаются к commits, а не к mutable workspace worker.

### GIT-011. Salvage результата сбойного прогона

Managed runner MUST NOT терять работу сбойной попытки Git-задачи. Если исполнитель завершился ошибкой, а workspace содержит изменения, runner до failure-отчёта:

1. коммитит изменения workspace;
2. публикует коммит в `result_remote` под `result_ref` этого Run;
3. при отказе remote использует тот же fallback, что и успешный Run: self-contained Git bundle, загруженный finalized-артефактом того же Run (`delivery=bundle`, `bundle_artifact_id`).

Публикация выполняется, только если `head_commit` отличается от `base_commit` Run. Публикация best-effort: её ошибка не отменяет и не задерживает failure-отчёт. Окно публикации = остаток дедлайна отчёта минус резерв (не более 20 с и не более половины остатка), но не более 60 с. Push получает не более половины окна и не более 30 с; из доли push и из бюджета bundle заранее вычтено ожидание закрытия пайпов сетевого git-хелпера (5 с). Если доля push не больше ожидания — push пропускается, bundle получает остаток. Если окно меньше 5 с — публикация пропускается, failure-отчёт уходит всегда. Если остатка окна после вычитания ожидания закрытия пайпов не хватает на минимальный шаг bundle (5 секунд), bundle не запускается: публикация завершается без него, и работа остаётся доступной только если push успел.

Bundle-fallback требует доступного source remote: bundle собирается из полной истории, а для этого нужен `git fetch --unshallow origin` из source-репозитория задачи. Если source remote недоступен, работа попытки не публикуется; остаётся только архив workspace без истории.

Отчёт о падении MAY содержать optional-блок:

```json
{
  "salvaged": {
    "base_commit": "0123456789abcdef...",
    "head_commit": "abcdef0123456789...",
    "result_ref": "refs/heads/taskmesh/TASK-123/RUN-456",
    "delivery": "remote",
    "bundle_artifact_id": "00000000-0000-0000-0000-000000000000"
  }
}
```

`bundle_artifact_id` присутствует только при `delivery=bundle`. Наличие блока обратно совместимо: клиент без него сообщает обычный сбой.

Сервер MUST хранить `salvaged` отдельно от `result` и `error` (колонка `task_runs.salvaged`) и отдавать его в read model Run, включая `task_get` и Git handoff без credentials. Событие падения MAY дополнительно нести флаг `salvaged`, не меняя набор прежних полей.

Salvage **не является принятым результатом**:

- Run остаётся `failed`, Task переходит в `ready`/`failed` по обычным правилам §9.3;
- review-семантика не меняется: review не создаётся, Task не переходит в `review`;
- `failed_attempts` и failure budget расходуются ровно как при обычном сбое;
- статус `salvaged` не даёт права на approve, merge или автоматическое продолжение.

Следующая попытка по-прежнему стартует от `base_commit` Task: автоматическое продолжение от `head_commit` сбойного Run не входит в baseline и требует отдельного решения.

### 26.2. Review record

`changes_requested` создаёт immutable Review record:

| Поле | Назначение |
|---|---|
| `id` | Review ID |
| `task_id`, `run_id` | Проверенный результат |
| `task_revision` | Проверенные требования |
| `head_commit` | Проверенный Git result |
| `reviewer_id` | Reviewer identity |
| `decision` | `approved` или `changes_requested` |
| `summary` | Итог review |
| `findings` | Список структурированных замечаний |
| `resolved_finding_ids` | Id findings предыдущего `changes_requested` Review, закрываемых этим Review (FIND-014) |
| `created_at` | Server timestamp |

Finding содержит stable `id`, severity, optional path/line, body и required flag. Review использует request key и task-row transaction.

### FIND-001. Канонический источник findings

`Review` — единственный канонический источник findings. Finding хранится внутри immutable Review со стабильными `id`, `severity`, optional `path`/`line`, `body` и `required`. Сервер MUST NOT изменять, удалять или переупорядочивать с изменением идентичности findings созданного Review; закрытие finding фиксируется новым Review, а не правкой старого.

### REWORK-001. Переход при changes requested

После `changes_requested`:

- проверенный Run остаётся `succeeded`, но результат не approved;
- Task переходит из `review` в `ready`;
- active Run отсутствует;
- старый fencing token не позволяет сдать новый результат;
- прежний Git ref и Review record сохраняются;
- review rework не увеличивает `failed_attempts`.

### REWORK-002. Новый Run и continuation

Доработка создаёт новый Run только через обычный claim. Новый Run содержит:

- `continuation_of = предыдущий run_id`;
- `review_id = changes-requested review`;
- `base_commit = предыдущий head_commit` для Git-результата, либо `null` для non-Git результата;
- новый fencing token;
- новый уникальный result ref для Git-результата.

`Review.task_revision` — content revision требований, проверенная reviewer (legacy wire-имя content token; аддитивный алиас `content_revision` равен ему). При `changes_requested` и доставке findings содержание `instructions`, `acceptance_criteria`, `context` и содержательный `task_snapshot` MUST оставаться неизменным. Новый Run получает тот же содержательный snapshot, что и проверенный Run; run-specific поля (`run_id`, lease, fencing, `continuation_of`, `review_id`, новый `result_ref`) исключением не являются. Это выражено численно: `Task.ContentRevision` не меняется на state-переходах, а новый Run получает `TaskRevision = TaskSnapshot.ContentRevision = Task.ContentRevision`. Числовая `Task.revision` — отдельная lifecycle version (token `expected_revision`): она растёт на каждом успешном изменении строки, включая state-переходы, и не является частью содержательного инварианта. Изменение требований выполняется отдельным content PATCH до claim (см. FIND-002).

### FIND-002. Ревизия требований при rework

У Task два разных монотонных номера. `Task.revision` — lifecycle version: растёт на каждом успешном изменении строки и является единственным optimistic-concurrency token (`expected_revision` в PATCH / `task_update`). `Task.content_revision` — content identity: растёт только на содержательном PATCH. Content fields — все поля `UpdateRequest`, кроме `RequestKey` и `ExpectedRevision` (включая `priority`, `max_attempts`, зависимости add/remove dependency и поля execution/assignment contract); `status`, `current_run_id`, fencing, `failed_attempts` и lease/lock данные content revision не меняют. `additional_attempts` в requeue меняет `max_attempts` и потому является content change.

`Review.task_revision` неизменяема и равна content revision проверенного Run (`Run.task_revision` / `TaskSnapshot.content_revision`); аддитивный `Review.content_revision` — её явный алиас, отдельная колонка не заводится. Проверка `task_review.task_revision` сверяется с content token, а не с lifecycle revision. Новый Run при rework получает актуальный `Task.content_revision` в snapshot и `Run.task_revision`; блок continuation при этом сохраняет исторический token Review (`task_revision`/`content_revision`). Findings не изменяют ни один из двух номеров и не копируются в Task.

### FIND-004. Findings в continuation claim

Если claim создаёт Run как continuation после `changes_requested`, ответ MUST содержать блок `continuation` с `review_id`, `continuation_of`, `task_revision`, `content_revision`, `head_commit`, `summary` и полным `findings` исходного Review. `continuation.task_revision` совпадает с `Review.task_revision`, а `continuation.content_revision` равен тому же content token; `head_commit` совпадает с проверенным head либо равен `null` для non-Git результата. Для обычного claim блок отсутствует или `null`; replay с тем же `request_key` возвращает идентичный сохранённый ответ.

### FIND-013. Паритет `finding.id`

REST и MCP `task_review` одинаково обрабатывают `finding.id`: переданный клиентом id сохраняется, а отсутствующий генерируется сервером. Уникальность id внутри одного Review и ошибки валидации одинаковы на обоих транспортах.

### FIND-014. Закрытие findings повторным Review

Review содержит поле `resolved_finding_ids` — список id findings, которые этот Review закрывает по отношению к предыдущему `changes_requested` Review той же задачи; для исторических Review и Review без закрытых findings поле пусто. Непустой список допустим только если такой предыдущий Review существует до текущего, и каждый id обязан принадлежать findings именно последнего такого Review. Дубли id в запросе и чужой или несуществующий id отклоняются с `invalid_request` (для чужого/несуществующего id — с detail). Пустой список не меняет поведение. Только reviewer закрывает findings новым Review; прежний Review не редактируется.

### REWORK-003. Assignment policy

После review Task сохраняет исходного исполнителя и одну из policies. При создании Task default — `any`; после `changes_requested` default — `prefer_original`:

- `prefer_original` — исходный agent имеет exclusive preference до обязательного конечного `preferred_until`, затем Task доступен другим совместимым agents;
- `original_only` — только исходный agent;
- `any` — любой совместимый agent.

Preference относится к agent identity, а не к старому process или LLM session. При **каждом** changes requested `preferred_agent_id` устанавливается в `reviewed_run.agent_id`, а `continuation_of` ссылается на тот же reviewed Run. Поэтому после доработки другим agent следующий цикл предпочитает уже его, а не исчезнувшего первого worker.

Отсутствие push notification не мешает работе: universal agent использует `task_claim`, `task_get`, `run_git_handoff_get` и `event_list`; continuation и событие `task.reviewed` предоставляют findings без восстановления прежней LLM session. Managed runner получает доработку при следующем polling.

### REWORK-004. Другой или offline worker

При `prefer_original` после timeout другой worker получает прежний результат через тот же Git remote/bundle. Resume прежней LLM session не требуется и не влияет на корректность.

При `original_only` Task остаётся готовой к claim исходным agent и явно отображается в scheduling diagnostics как ожидающая его.

### REWORK-005. Повторный review

Worker возвращает новый `head_commit` и MAY связать summary с resolved finding IDs (поле `resolved_finding_ids` Review, FIND-014). Reviewer независимо проверяет:

- новый head является потомком прежнего reviewed head;
- замечания исправлены;
- полный diff против актуального target;
- checks выполнены на новом SHA.

Только reviewer закрывает findings. После возврата Task на доработку exact idempotent replay прежнего Complete возвращает сохранённый historical response без мутации; Complete старого Run с новым request key или другим fingerprint отклоняется и не может изменить Task.

## 27. Deployment и эксплуатация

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

## 28. Технологический baseline

Для первой реализации фиксируется:

- Go `1.27+`; reference development toolchain — `1.27.4`;
- `net/http` для HTTP server;
- OpenAPI-first contract; generated bindings и/или contract tests MUST исключать расхождение document и handlers;
- PostgreSQL driver `pgx`;
- `goose` для migrations;
- официальный MCP Go SDK после проверки актуальной документации;
- один Go module с отдельными entrypoints `taskmesh-server`, `taskmesh-mcp` и `taskmesh-admin`;
- Docker Compose;
- Caddy;
- `go test` и `go test -race` для unit/in-process tests, реальные PostgreSQL integration/concurrency tests обязательны.

Go concurrency MUST NOT использоваться как замена PostgreSQL ownership: goroutines, channels и in-memory mutexes не координируют глобальный claim.

Точные library versions, HTTP/OpenAPI code generation approach и MCP SDK setup выбираются по актуальной документации на момент реализации и не меняют предметный протокол.

## 29. MVP scope

### Входит

1. `taskmesh-admin` bootstrap для projects, agents, scopes, capabilities и credentials.
2. Task CRUD, revisions, hierarchy и review/resolve/requeue.
3. Runs, idempotent claim, heartbeat, complete/fail/block/release/cancel.
4. Lease takeover, fencing и transactional run-mutation serialization.
5. Request-key idempotency для create/claim/state transitions.
6. Dependencies, транзитивная блокировка и cycle prevention.
7. Workspace read/write и exclusive resource locks.
8. REST/OpenAPI.
9. Remote MCP и универсальный `taskmesh-mcp` stdio client с полным task lifecycle.
10. Events и checksummed immutable artifacts.
11. Git remote profiles, unique result refs, reviewer handoff, dependency integration и structured review rework.
12. Git bundle fallback через artifacts.
13. Docker Compose deployment.
14. Concurrency, compatibility, Git handoff/rework, recovery и clean-bootstrap tests.
15. Согласованный backup/restore PostgreSQL и artifact volume.

### Не входит

- Managed runner implementation.
- Native plugins для отдельных harness.
- Local agent-node.
- Generic GUI.
- Автоматический merge/deploy.
- S3.
- OAuth/OIDC authorization server.
- Strict global fair scheduling.

`execution_policy=managed` резервируется в модели, но до появления runner такие задачи не могут быть claimed. Явный claim по `task_id` возвращает `managed_execution_required`; generic `claim_next` возвращает обычный no-claim result, а scheduling diagnostics доступны через `task_get/list`.

## 30. Критерии приёмки MVP

### ACC-001. Матрица подключения без разработки

| Profile | Reference stock client | Разрешённая настройка | Запрещённое условие |
|---|---|---|---|
| `R-MCP` | OpenCode `v2.4.3` и Qwen Code `0.24.6` | MCP URL + bearer header | Локальный TaskMesh component или harness plugin |
| `S-MCP` | Qwen Code `0.24.6` как stock stdio MCP host | Generic `taskmesh-mcp` command + credentials | Harness-specific adapter/plugin или изменение TaskMesh под Qwen |
| `HTTP` | Harness с shell + stock HTTP client | OpenAPI URL + credentials | MCP или custom integration code |

Для каждого MCP profile выполняется create → idempotent claim → progress → event_list → small artifact → complete. Форм-фактор desktop/IDE не требует отдельного server code: он использует один из этих же профилей. Release compatibility report фиксирует фактически проверенные версии клиентов; непроверенные transport/auth сочетания не заявляются как поддерживаемые.

### ACC-002. HTTP без MCP

Harness с shell capability выполняет полный lifecycle, включая resolve/review и artifacts, через документированный OpenAPI.

### ACC-003. Один ownership

50 параллельных requests с разными request keys на claim одной Task создают ровно один активный Run; остальные получают корректный no-claim/conflict result.

### ACC-004. Параллельные задачи

N задач и M клиентов не приводят к дублированию ownership; независимые задачи выполняются параллельно.

### ACC-005. Takeover

Истёкший Run закрывается новым claim, fencing token увеличивается, старый client не может отправить heartbeat/complete.

### ACC-006. Mutation/takeover races

Повторяемые tests для heartbeat, progress, complete, fail, block, release и artifact finalize против takeover подтверждают сериализацию через task row, отсутствие двойного ownership и невозможность мутации старого Run после takeover. Отдельно проверяются races cancel/complete, cancel/review и cancel/resolve/requeue; итог зависит только от порядка transactional transition.

### ACC-007. Идемпотентность

Повтор create с тем же key/fingerprint возвращает ту же Task; другой payload даёт conflict. Повтор complete возвращает сохранённый response после `done/review` и после API restart, не создавая новых переходов. Тот же key и body для другого Run/Task возвращают `idempotency_conflict`, а не response исходного ресурса.

### ACC-008. Зависимости

Задача не выдаётся до `done` зависимостей; цикл отклоняется; failed и cancelled dependencies рекурсивно блокируют потомков. После `requeue` dependency, но до `resolve`, потомок остаётся `blocked`; после resolve проверяются переходы `blocked → pending → ready` без bypass claim.

### ACC-009. Workspace

Два write claims одного `host_id + workspace_id` не сосуществуют; write/read и read/write races отклоняют конфликтующий claim; совместимые reads работают параллельно. Locks освобождаются при success, fail, block, release, cancel и takeover.

### ACC-010. Resources

Эксклюзивный resource выдаётся одному Run и освобождается при каждом выходе из active, включая fail, block и takeover.

### ACC-011. Revision snapshot

Содержательный/dependency/execution PATCH в `running/review` отклоняется, поэтому старый Run не может завершить невыполненную новую revision. Для разрешённых статусов PATCH со stale `expected_revision` отклоняется. Review без совпадающих `run_id/task_revision` не может approve чужой или устаревший результат.

### ACC-012. Authorization

Agent не может читать/claim задачи запрещённого проекта, изменить чужой Run, вызвать review/resolve/requeue без scope или скачать чужой artifact.

### ACC-013. Cancel и restart

Cancel отражается в следующем client response; рестарт API не создаёт дублей, не теряет ownership и сохраняет idempotency records.

### ACC-014. Нет скрытой зависимости от адаптеров

Все сценарии выполняются без OpenCode/Qwen/Pi-specific plugins и launch wrappers. `R-MCP` не требует локального TaskMesh component; `S-MCP` использует только один generic `taskmesh-mcp` без harness-specific ветвлений.

### ACC-015. Restore

На чистом контуре восстанавливаются PostgreSQL и artifact volume; проверяются Tasks, Runs, fences, locks, idempotency records, artifact references, наличие content и SHA-256 samples.

### ACC-016. Blocked lifecycle

На REST и MCP проходит `running → blocked → ready/pending → running → done`; resolve не создаёт Run напрямую и освобождённые при block locks доступны другим задачам.

### ACC-017. Claim retry

Потерянный claim response повторяется с тем же request key: возвращается исходный Run, не происходит захват другой Task. Другой payload с тем же key отклоняется. После takeover replay не позволяет работать без успешного ownership check.

### ACC-018. Attempt budget

Проверяются backoff/`available_at`, последняя retryable failure, истечение последней разрешённой попытки, release, block, review rework и admin requeue с `additional_attempts`. Explicit claim исчерпанной Task возвращает `attempts_exhausted` и никогда не подставляет другую Task. История Runs не сбрасывается и failure budget не обходится.

### ACC-019. Review parity

На REST и MCP `complete` с required review переводит Task в `review`; approve даёт `done`; changes requested даёт `ready`, а новый Run появляется только после обычного claim.

### ACC-020. Artifact contract

REST multipart и MCP base64 small-artifact paths сохраняют content, проверяют SHA-256, ограничивают размер и запрещают mutation после finalize. MCP large-artifact request получает явный limit error; large upload/download проверяется через `HTTP` profile. Complete с unfinalized/чужим artifact отклоняется.

### ACC-021. Clean bootstrap

На пустом deployment встроенная `taskmesh-admin` создаёт project/agent/scopes/capabilities, однократно выдаёт token и позволяет пройти ACC-001 без optional `agentctl`, SQL или предварительно созданных records.

### ACC-022. Managed scheduling diagnostics

До реализации runner явный claim managed Task возвращает `managed_execution_required`; generic no-claim остаётся `204/claimed:false`, а `task_get/list` показывают причину.

### ACC-023. Request-key matrix

Для **каждой** request-key операции — create, update, claim, complete, fail, block, release, cancel, resolve, requeue, review и artifact creation — параметризованный acceptance test проверяет:

1. same key + same fingerprint возвращает сохранённый response;
2. same key + другой payload возвращает `idempotency_conflict`;
3. same key/body + другой target resource ID возвращает `idempotency_conflict`;
4. concurrent same key создаёт не более одной domain mutation;
5. replay после API restart сохраняет то же поведение;
6. не появляются повторные Runs, transitions, audit events или artifacts.

Отдельно проверяется progress event ID: retry не создаёт дубликат, а event replay после takeover не воскрешает старый Run. MCP `event_list` возвращает тот же cursor sequence, что и REST.

### ACC-024. GitHub/SourceCraft remote handoff

На тестовых репозиториях обоих хостов удалённый worker публикует уникальную result ref, а локальный reviewer получает handoff через публичный REST/MCP read model и забирает ref своими read credentials без подключения к машине worker. Проверяются fetched `head_commit`, `base_commit` ancestry и отдельный review worktree. Profiles настраиваются только через публичный admin CLI, без SQL. TaskMesh не требует собственных Git credentials для self-reported handoff.

### ACC-025. Возврат на доработку

Проверяются `changes_requested → ready → новый Run → новый result ref → approve`:

- тот же worker получает findings и continuation;
- при `prefer_original` после timeout другой worker скачивает прежний commit и продолжает без старой LLM session;
- при `original_only` посторонний claim отклоняется;
- новый head является потомком reviewed head;
- exact replay прежнего complete возвращает historical response без мутации, а complete старого Run с новым key/payload отклоняется;
- два цикла A → B → changes requested устанавливают preference и continuation для B;
- review rework не расходует failure budget.

### ACC-026. Code dependency integration

Один `done` Git input передаёт свой head как базу зависимой Task. При нескольких прямых Git inputs claim без registered integration manifest отклоняется; non-Git dependencies в manifest не попадают. Внешний integrator регистрирует manifest через revisioned PATCH. Server проверяет состав manifest, а reviewer/CI — фактические ancestors/checks integration commit. Специальная integration Task и автоматический merge не используются.

### ACC-027. Git bundle fallback

Worker без push access передаёт self-contained bundle с server-issued result ref через finalized artifact того же Run. Reviewer скачивает content, проверяет SHA-256, делает fetch именно этой ref в чистый repository без source remote и получает заявленные base/head ancestry. Large bundle использует HTTP profile; patch-only result отклоняется.

### ACC-028. Git integrity и remote allowlist

Произвольный remote вне project profile отклоняется. SHA mismatch, отсутствие base ancestry, duplicate result ref и handoff uncommitted changes отклоняются. До approve mutation старого ref обрабатывается через changes requested/новый Run; после approve integrator блокирует mismatch, а operator создаёт новую связанную Task без requeue done. Result refs и bundle artifacts доступны до окончания retention/review/integration.

### ACC-029. Salvage работы сбойного прогона

При retryable failure Git-задачи с изменённым workspace runner до failure-отчёта коммитит workspace и публикует коммит под `result_ref` этого Run; при отказе remote work доставляется bundle-артефактом того же Run. Неизменённый workspace (включая `task.json` и `agent.log`, которые пишет сам runner) не коммитится и не публикуется: пустого коммита и блока `salvaged` нет. Сервер хранит блок отдельно от `result` и `error`, отдаёт его в `task_get` и Git handoff и отбрасывает блок, который не совпадает с handoff прогона или не проходит проверку delivery, SHA и UUID артефакта. Run остаётся `failed`, review не создаётся, `failed_attempts` не меняется; bundle-fallback требует доступного source remote для `fetch --unshallow`.

### ACC-030. Review findings read parity

Для одного `changes_requested` REST и MCP `task_get` возвращают одинаковые `reviews`/`last_review`, REST и MCP `task_claim` continuation возвращают одинаковые `review_id`/`continuation_of`/`task_revision`/`summary`/`findings`, а REST и MCP `event_list` возвращают один `task.reviewed` payload и cursor sequence.

### ACC-031. Findings без Git handoff

Для non-Git Task или Run без `run_git_results` `GET /v1/runs/{id}/git-handoff` и `run_git_handoff_get` возвращают успешный read model с `findings` соответствующего Review и явными null/`git_available=false` Git-полями. Отсутствие Git handoff не даёт `not_found` и не очищает findings.

### ACC-032. Revision и отсутствие дублирования

После `changes_requested` новый Run имеет тот же `task_revision` и содержательный `task_snapshot`, Review остаётся immutable, а `Task.instructions` не содержит автоматически добавленных findings. Отдельный revisioned PATCH меняет revision только по обычным правилам `expected_revision`; числовая `Task.revision` при state-переходах не является содержательной revision.

### ACC-033. Project-read authorization

Caller без `tasks:read` не получает findings через REST или MCP ни из `task_get`, ни из continuation claim, ни из `event_list`, ни из Git handoff. Caller с разрешением на другой project не получает findings и не получает обходного ответа из-за отсутствия Git handoff.

### ACC-034. Backward-compatible clients

Клиент, не знающий additive fields, успешно выполняет прежний lifecycle и не получает новых обязательных request parameters. Повтор review с тем же request key не создаёт второй Review/event; старые исторические события без новых полей остаются читаемыми.

## 31. Последующие этапы

1. Generic `agentctl` как удобный OpenAPI client.
2. Managed runner и reference headless execution.
3. Local agent-node для automatic session/workspace binding.
4. Дополнительные стандартные MCP authorization flows.
5. S3 artifacts.
6. Metrics, quotas и scheduling improvements.
7. Отдельный side-effect executor с fencing-aware authorization.
8. Merge queue для coding workflows.
9. Опциональная интеграция observer и OpenCode —
   [OBS-SPEC-001](OPENCODE_OBSERVER.md). Она не входит в baseline, не добавляет
   обязательных профилей и не меняет требования этого документа.

Эти этапы MUST NOT менять базовое свойство: новый harness, совместимый с документированным `R-MCP`, `S-MCP` или `HTTP` profile, подключается к TaskMesh без предварительной разработки harness-specific адаптера.
