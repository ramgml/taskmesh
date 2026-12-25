# Предложение: сущность `task_comments`

Статус: проект предложения, не нормативный документ. Реализация не выполнена.
Этот файл не изменяет `docs/SPEC.md`, `docs/DECISIONS.md` или действующий API.
После одобрения требования нужно синхронно внести в нормативные документы,
OpenAPI/MCP-контракты и только затем реализовать миграцию и код.

## 1. Резюме решения

`task_comments` — отдельная неизменяемая сущность для коротких сообщений в
контексте задачи. Она предназначена для обсуждений между исполнителем,
reviewer и оператором, а не для доставки reviewer findings.

Предлагается:

- хранить комментарии в отдельной таблице `task_comments`;
- связывать комментарий с `task`, а при необходимости — с `run`, `review` и
  конкретным `finding`;
- сделать автора серверным значением из authenticated principal;
- разрешить создание через новый scope `tasks:comment`, а не через
  `tasks:create`;
- сделать комментарии immutable в MVP: без `PATCH`, `DELETE`, `edited_at` и
  soft delete;
- публиковать metadata-only событие `task.commented` в канонический
  `task_events` в той же транзакции, что и комментарий;
- отдавать комментарии через `task_get` bounded preview и отдельный cursor-
  paginated read endpoint/tool;
- не включать body в events, observer views, observer outbox и логи.

Это дополнение не меняет канонический источник Review: `Review` и
`review_findings` остаются единственным источником findings по
`FINDINGS_DELIVERY_SPEC`.

## 2. Проблема и пользователи сценариев

### 2.1. Что не решает `ReviewFinding`

`ReviewFinding` хорошо описывает структурированное требование исправления:
он принадлежит immutable Review, связан с конкретным результатом и закрывается
новым Review. Он не подходит для произвольных сообщений, которые:

- не являются решением reviewer;
- относятся ко всей задаче, а не к проверенному head;
- нужны до review, между двумя попытками или после approved;
- должны сохранять автора и хронологию обсуждения;
- могут ссылаться на review/finding, но не изменяют их.

Добавлять такой текст в `Task.instructions` или `Task.context` нельзя. Это
изменяет или загрязняет snapshot задачи, не даёт append-only истории, ломает
проекцию автора и затрудняет pagination.

### 2.2. Основные сценарии

1. **Worker → operator.** Исполнитель оставляет вопрос о неоднозначном
   требовании, не меняя instructions и не блокируя задачу сам по себе.
2. **Operator → worker.** Оператор оставляет пояснение перед следующим claim.
3. **Reviewer → worker.** Reviewer пишет пояснение к review или finding, но
   решение и канонические findings остаются в Review action.
4. **Worker → reviewer.** Worker добавляет контекст к результату или ответ на
   finding, ссылаясь на `run_id`/`finding_id`; это не является approve.
5. **Аудит.** Клиент получает устойчивую хронологию сообщений и видит автора,
   не читая свободный текст из событий.
6. **Polling.** Клиент получает `task.commented` через `event_list`, после
   чего читает комментарий обычным project-read запросом.

Комментарии не являются заменой `task.progress`, `Run.result`, Review или
findings. Для машинного состояния и переходов нужно использовать существующие
команды.

## 3. Модель домена

### 3.1. Поля

| Поле | Тип | Обязательность | Семантика |
|---|---|---:|---|
| `id` | UUID | да | Серверный стабильный идентификатор комментария. |
| `task_id` | UUID | да | Задача и authorization boundary. |
| `author_id` | UUID | да | `principal.AgentID`; клиент не может выбрать другого автора. |
| `run_id` | UUID | нет | Необязательная ссылка на Run, о котором идёт речь. Не означает ownership. |
| `review_id` | UUID | нет | Необязательная ссылка на immutable Review той же задачи. |
| `finding_id` | UUID | нет | Domain ID finding из `review_findings`; допустим только вместе с `review_id`. |
| `body` | text | да | Текст сообщения, без семантики Markdown на уровне хранения. |
| `created_at` | timestamptz | да | Server timestamp; не берётся из запроса клиента. |

`finding_id` в существующей схеме уникален в паре `(review_id, finding_id)`.
Поэтому он не является самостоятельной ссылкой без `review_id`. Сервис
должен проверить, что `finding_id` принадлежит указанному `review_id`, а
`review_id`, `run_id` и `task_id` принадлежат одной задаче.

`run_id` может ссылаться на завершённый, failed или старый Run. Комментарий
не является mutation Run и не требует fencing token. Если ссылка передана,
она служит только для навигации и контекста.

### 3.2. Immutability и `edited_at`/soft delete

В MVP предлагается **не добавлять** `edited_at`, `deleted_at`, `edited_by` и
`deleted_by`:

- тело и автор не меняются после создания;
- нет `PATCH` и `DELETE` комментария;
- повтор запроса с тем же `request_key` возвращает исходную запись;
- event и история не требуют сложных семантик `edited`/`deleted`;
- отсутствие soft delete не скрывает факт сообщения от аудита и не создаёт
  неоднозначность для cursor pagination.

Soft delete кажется безопаснее физического удаления, но фактически добавляет
новое состояние, права модерации, событие удаления, правила pagination и
вопрос: должен ли удалённый текст оставаться в backup и idempotency response.
Для текущего conversation scope это преждевременно.

Если появится нормативное требование редактирования или удаления, его нужно
проектировать отдельным решением: минимум `edited_at`/`edited_by`,
`deleted_at`/`deleted_by`, immutable revision/event history, отдельный scope и
правила для observer. Нельзя добавлять эти поля как «запас» без определённой
семантики.

## 4. Эскиз хранения и миграции

Предлагается новая goose-миграция, например
`migrations/00005_task_comments.sql`, после текущих миграций. Это эскиз, а не
готовая миграция:

```sql
-- +goose Up
-- +goose StatementBegin

CREATE TABLE task_comments (
    id          uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id     uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    author_id   uuid        NOT NULL REFERENCES agents (id) ON DELETE RESTRICT,
    run_id      uuid        REFERENCES task_runs (id) ON DELETE SET NULL,
    review_id   uuid        REFERENCES task_reviews (id) ON DELETE SET NULL,
    finding_id  uuid,
    body        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT task_comments_body_check
        CHECK (length(body) > 0),
    CONSTRAINT task_comments_finding_review_check
        CHECK (finding_id IS NULL OR review_id IS NOT NULL),

    -- finding_id is scoped by review_id in review_findings.
    CONSTRAINT task_comments_finding_fk
        FOREIGN KEY (review_id, finding_id)
        REFERENCES review_findings (review_id, finding_id)
        ON DELETE SET NULL
);

CREATE INDEX task_comments_task_created_idx
    ON task_comments (task_id, created_at DESC, id DESC);

CREATE INDEX task_comments_author_created_idx
    ON task_comments (author_id, created_at DESC);

CREATE INDEX task_comments_run_created_idx
    ON task_comments (run_id, created_at DESC)
    WHERE run_id IS NOT NULL;

CREATE INDEX task_comments_review_created_idx
    ON task_comments (review_id, created_at DESC)
    WHERE review_id IS NOT NULL;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS task_comments;
-- +goose StatementEnd
```

Пояснения к DDL:

- `task_id ON DELETE CASCADE` соответствует тому, что комментарий не имеет
  смысла после удаления Task. При обычном API Task не удаляется, но это
  определяет поведение backup/administrative cleanup.
- `author_id ON DELETE RESTRICT` сохраняет авторство и не допускает удаления
  агента, пока на него ссылается audit-данные. Это согласуется с
  `task_runs.agent_id` и `task_reviews.reviewer_id`. Процедура удаления
  project/agent должна учитывать это ограничение.
- `run_id ON DELETE SET NULL` оставляет комментарий, если независимая
  административная операция удалит Run.
- `review_id ON DELETE SET NULL` и составной FK для finding не оставляют
  dangling link. При удалении Review ссылка на Review/Finding обнуляется;
  body комментария сохраняется. В обычном lifecycle Review immutable.
- Простого FK недостаточно, чтобы проверить, что `task_reviews.id` и
  `task_comments.task_id` относятся к одной Task. Сервис должен проверять это
  внутри транзакции после блокировки Task. При необходимости можно добавить
  database trigger или составные уникальные/FK-ограничения, но это следует
  решить до реализации. Вставка через transport не должна быть единственным
  местом, где можно обойти проверку.
- `length(body) > 0` не заменяет проверку размера и whitespace-only. Сервис
  отдельно проверяет UTF-8 byte length и непустой текст после trim.

Идемпотентность не требует добавлять `comment_id` в
`idempotency_records`: сохраненный canonical response содержит созданный
comment, а `task_id` уже есть в target. Можно добавить `comment_id` для
диагностики, если это потребуется, но это не часть минимальной схемы.

## 5. API

### 5.1. REST

| Операция | Endpoint | Scope | Request | Response |
|---|---|---|---|---|
| Создать | `POST /v1/tasks/{id}/comments` | `tasks:comment` + project membership | `body`, optional `run_id`, `review_id`, `finding_id`, обязательный `request_key` в body или `X-Request-Key` | `201`, `{ "comment": Comment }`; replay возвращает тот же canonical response |
| Список | `GET /v1/tasks/{id}/comments?cursor=&limit=` | `tasks:read` + project membership | opaque keyset `cursor`, `limit` | `200`, `{ "comments": [], "next_cursor": null }` |
| Preview в task read | `GET /v1/tasks/{id}?comments_limit=&comments_cursor=` | `tasks:read` + project membership | bounded comments parameters | существующий response плюс `comments`, `comments_next_cursor` |

Тело создания:

```json
{
  "body": "Проверил сценарий с пустым input; нужно уточнить ожидаемый код.",
  "run_id": "optional-uuid",
  "review_id": "optional-uuid",
  "finding_id": "optional-finding-uuid",
  "request_key": "comment-2026-12-04-001"
}
```

`author_id`, `id` и `created_at` игнорировать из тела нельзя: неизвестные или
попытки подмены этих полей должны быть отклонены как invalid request. Если
одновременно переданы body и `X-Request-Key`, они должны совпадать по
существующему правилу request key.

`PATCH` и `DELETE` в MVP отсутствуют. `GET /v1/tasks/{id}/comments` является
каноническим способом получить произвольное число комментариев. Переход на
новый cursor не зависит от offset и не пропускает строки из-за новых вставок.

### 5.2. MCP

| Tool | Scope | Аргументы | Response |
|---|---|---|---|
| `task_comment_create` | `tasks:comment` + project membership | `task_id`, `body`, optional `run_id`/`review_id`/`finding_id`, `request_key` | `{ "comment": Comment }` |
| `task_comments_list` | `tasks:read` + project membership | `task_id`, optional `cursor`, `limit` | `{ "comments": [], "next_cursor": null }` |
| `task_get` (расширение) | `tasks:read` + project membership | optional `comments_limit`, `comments_cursor` | существующий read model плюс bounded comments |

REST и MCP должны вызывать один application service и один comment store.
Проверки ссылок, лимитов, authorization и идемпотентности не должны
дублироваться в transport handlers.

### 5.3. `task_get` и pagination

Чтобы `task_get` не превращался в неограниченный conversation dump, предлагается
такая additive read model:

```json
{
  "task": {},
  "runs": [],
  "reviews": [],
  "last_review": null,
  "comments": [],
  "comments_next_cursor": "opaque-cursor-or-null"
}
```

- default `comments_limit` — 50;
- maximum `comments_limit` — 100;
- допустимые значения — от 1 до 100, с отдельным явным значением `0` для
  подавления preview, если это необходимо клиенту;
- порядок — `created_at DESC, id DESC`, как у reviews;
- cursor кодирует последнюю пару `(created_at, id)` и является opaque;
- отдельный endpoint/tool использует тот же cursor format и тот же порядок.

Это сознательно отдельный `comments_limit`, а не переиспользование
`reviews_limit`: Review и comment имеют разные темпы роста и разные риски
размера ответа. Поля `reviews` и `comments` не должны смешиваться в одну
хронологию.

## 6. Идемпотентность и транзакционные инварианты

Создание комментария — изменяющая команда с обязательным `request_key`.
Предлагаемое operation name: `task.comment.create`.

Fingerprint должен включать `task_id`, `body`, `run_id`, `review_id` и
`finding_id`, но не включать server timestamp, transport или сгенерированный
`comment.id`. Scope ключа остаётся `agent identity + operation + request_key`.

Обязательные свойства:

1. Первый запрос резервирует key, блокирует Task row, валидирует project/link
   ownership, лимиты и вставляет comment.
2. В той же транзакции вставляется `task.commented` и завершается
   idempotency record с canonical response.
3. Повтор с тем же key и тем же payload возвращает тот же comment и не создаёт
   второй comment или event.
4. Тот же key с другим payload возвращает `idempotency_conflict`.
5. Потеря ответа, рестарт API и конкурентные одинаковые запросы не создают
   дубликатов.
6. REST и MCP используют одну операцию и canonical fingerprint. Повторять
   через другой транспорт с тем же key должно быть безопасно и возвращать
   тот же response, если это совместимо с текущим общим idempotency policy.

Удержание Task row lock на время count+insert нужно для hard cap комментариев
и предотвращает гонку двух последних вставок. Это не ownership lock и не
заменяет fencing: комментарий не изменяет Run.

## 7. Авторизация и безопасность

### 7.1. Чтение

Чтение комментариев, включая их body, требует одновременно:

- `tasks:read`;
- membership/allowlist caller в `Task.project_id`.

Проверка должна начинаться с Task и project authorization, затем загружать
comments. Запрос к чужой задаче не должен раскрывать наличие comment, body,
review, finding или run.

### 7.2. Создание и авторство

Предлагается новый scope `tasks:comment`. `tasks:create` означает право
создавать Task и не должен автоматически давать право писать в любую задачу
проекта. Разделение нужно по принципу least privilege: service identity,
которая создаёт задачи, может не быть участником всех conversations, а
read-only агент не должен получить write побочно.

Создание требует `tasks:comment` и project membership. Scope `review` сам по
себе не даёт ни чтения, ни создания комментариев; reviewer, которому нужна
такая функция, получает `tasks:comment` отдельно. Scope `administration` может
выдавать этот grant обычным механизмом управления identity, но не подменяет
проверки project boundary.

`author_id` всегда равен authenticated `principal.AgentID`. Нельзя передать
чужой `author_id`, а комментарий не переносится между агентами при replay.
Переданные links не расширяют права: `run_id`, `review_id` и `finding_id`
должны относиться к той же Task и тому же project. Автору не требуется быть
владельцем указанного Run: comment — project conversation, а не Run mutation.
Это решение можно ужесточить отдельным правилом для worker-only deployment.

### 7.3. Секреты и untrusted input

Body — untrusted input. В нормативном тексте нужно явно повторить запрет:
токены, пароли, private keys, production credentials и другой secret нельзя
помещать в комментарии.

Сервер не может надёжно доказать отсутствие секрета в произвольном тексте,
поэтому не следует обещать полную semantic secret detection. Реальные меры:

- body не пишется в structured logs и diagnostics;
- body не включается в `task_events.data`;
- body не включается в observer views/outbox/deliveries;
- body отдаётся только project-authorized read API;
- transport limits применяются до JSON decode;
- потенциальный секрет, уже отправленный клиентом, требует обычной процедуры
  rotation/revocation; комментарий не должен считаться безопасным хранилищем.

## 8. События и observer outbox

### 8.1. TaskMesh event

Предлагается новый append-only type `task.commented`.

Событие вставляется в `task_events` атомарно с `task_comments` и содержит
только metadata:

```json
{
  "comment_id": "uuid",
  "task_id": "uuid",
  "run_id": "uuid-or-null",
  "review_id": "uuid-or-null",
  "finding_id": "uuid-or-null"
}
```

`task_events.agent_id` содержит `author_id`. `task_events.task_id` содержит
Task. Body, а также произвольный excerpt или markdown, в событие не попадает.
Это сохраняет event stream пригодным для polling и не превращает audit в
вторую копию свободного текста.

`event_list` возвращает metadata event только caller с `tasks:read` и
project membership. Клиент, которому нужен body, вызывает comment read API.
Событие не означает изменение состояния Task, не создаёт Run и не запускает
review/approve.

### 8.2. Связь с observer

TaskMesh не должен делать dual write в `observer.observer_events`.
Канонический порядок такой:

```text
task_comments + task_events (одна транзакция TaskMesh)
    -> observer read-only views/poll
    -> observer.observer_events/outbox/deliveries (собственная транзакция)
```

В текущем observer design `observer_event_metadata` читает metadata
`task_events`, а observer сам решает, какие типы становятся actionable. В
MVP proposal:

- `task.commented` может быть виден observer как source metadata;
- существующие observer subscriptions (`review_ready`, `done`, `failed`,
  `blocked`, `cancelled`) не получают новую доставку автоматически;
- reconcile должен игнорировать неподдерживаемый тип, а не создавать
  уведомление с пустым или скрытым body;
- body комментария не добавляется ни в view, ни в observer outbox.

Если после запуска потребуется operator notification о новых комментариях,
это отдельное расширение observer protocol: новый `event_type`/subscription,
стабильный `event_key`, acceptance tests и metadata-only payload. Нельзя
неявно расширить observer outbox изменением только TaskMesh event type.

## 9. Лимиты и злоупотребления

Предлагаемые baseline defaults:

| Лимит | Значение | Правило |
|---|---:|---|
| `body` | 16 KiB UTF-8 bytes | `payload_too_large`; проверяется до записи, whitespace-only запрещён |
| request body | действующий `MaxRequestBytes` (1 MiB default) | transport limit остаётся общим для REST/MCP |
| comments per task | 10 000 | hard cap; проверка и insert под Task row lock |
| page default | 50 | keyset cursor |
| page maximum | 100 | значения выше отклоняются или нормализуются по общей policy; предпочтительно `invalid_request` |
| request rate | действующий per-agent rate limiter | отдельный unlimited comment path не вводится |

`comments per task` относится ко всем сохранённым immutable comments. При
достижении cap новый запрос получает отдельный стабильный код, например
`comments_limit_reached`; его нужно добавить в закрытый список error codes
при одобрении. Счётчик не должен вычисляться только в памяти или через
периодический reaper.

Отдельный per-project byte budget для comments в MVP не нужен: body bounded,
число строк bounded, PostgreSQL — source of truth. Если 10 000 комментариев
на одну задачу недостаточно или слишком много, изменение должно быть
конфигурационным/нормативным решением с тестом восстановления и pagination.

## 10. Почему не `Task.context` и не только event

### 10.1. `context` как минимальная альтернатива

`Task.context` не подходит как каноническое хранилище conversation:

- context изменяется revisioned PATCH-ем и входит в TaskSnapshot;
- нет append-only author/timestamp identity для отдельных сообщений;
- нет cursor pagination и hard per-task count;
- review/run/finding links пришлось бы кодировать невалидируемым JSONB;
- любой `task_get` получил бы мутабельную смесь инструкций и conversation;
- изменение context в `running`/`review` уже ограничено lifecycle rules.

Его можно использовать для небольшого структурированного metadata, но не для
произвольной истории комментариев.

### 10.2. Только отдельная event-запись

Запись body прямо в `task_events.data` кажется минимальной, но плоха для
conversation:

- event stream рассчитан на audit/polling и не является comment read model;
- события не удаляются, поэтому ошибочно отправленный секрет останется в
  основном audit и backup контуре;
- нет отдельного FK/индексов по review/finding и автора;
- event pagination смешивает comments с lifecycle/progress;
- observer и другие consumers могут случайно получить свободный текст;
- редактирование/модерация требует перепроектировать event payload.

Metadata-only `task.commented` полезен как уведомление, но не заменяет
`task_comments`.

### 10.3. Честная минимальная альтернатива

Если нужен только сигнал «по задаче появилось обсуждение», а body будет жить
во внешней системе, достаточно существующего event stream с новым
metadata-only type. Это минимальный вариант без новой сущности, но он не
даёт TaskMesh хранить и читать текст, не обеспечивает audit автора сообщения
в read model и не поддерживает conversation после сбоя внешней системы.

Следовательно, сущность оправдана только если TaskMesh должен быть каноническим
хранилищем body. Для текущей доставки findings она не нужна и не должна
внедряться вместо Review.

## 11. План реализации после одобрения

План перечисляет будущие изменения; в рамках этого предложения они не
выполняются.

1. **Нормативные документы.** Синхронно обновить `docs/SPEC.md` (Task read
   model, auth, events, limits, idempotency), `docs/DECISIONS.md`,
   `docs/AGENT_PROTOCOL.md`, `api/openapi.yaml` и MCP tool contract. Уточнить
   закрытый набор scopes и error codes.
2. **Миграция.** Добавить `migrations/00005_task_comments.sql`, schema test и
   проверку индексов/FK в migration tests. Проверить backup/restore references.
3. **Domain.** Добавить `TaskComment` и typed IDs/сериализацию в
   `internal/domain/model.go`/`ids.go`; добавить `ScopeTasksComment` и
   перечисление в `internal/domain/policy.go`.
4. **Persistence.** Создать `internal/store/postgres/commentstore/` с insert,
   list keyset, cursor encode/decode и transaction-aware methods. Добавить
   canonical `OpTaskCommentCreate` в
   `internal/store/postgres/idempotency.go`.
5. **Application service.** Создать comment service либо расширить общий task
   service: project authorization, link validation, body/count limits,
   Task-row lock, idempotency, comment/event atomicity. Не помещать SQL в
   handlers.
6. **Events.** Добавить `TypeTaskCommented` в event store и metadata-only
   payload. Проверить, что event list не читает body без отдельного comment
   read authorization.
7. **REST.** Добавить routes/handlers и request/response types в
   `internal/httpapi/handlers.go`, transport request-key policy и OpenAPI
   paths/schemas. Добавить `comments_limit`/`comments_cursor` в `getTask`.
8. **MCP.** Добавить `task_comment_create`, `task_comments_list` и аргументы
   comment preview в `internal/mcpserver/server.go`; REST и MCP должны
   использовать тот же service.
9. **Task read model.** Расширить `internal/service/tasks/service.go` и
   `taskstore`/detail projection bounded comments. Preserve existing
   `reviews_limit` semantics separately.
10. **Configuration.** Добавить comment body/count/page limits в
    `internal/config/config.go` только если их нужно настраивать; defaults и
    validation должны быть едиными для REST/MCP.
11. **Observer.** В первом варианте не писать в observer напрямую. Если
    metadata source view уже пропускает новый type, проверить, что reconcile
    его игнорирует. Для actionable comment notification отдельно обновить
    `docs/OPENCODE_OBSERVER.md`, observer tests и contract; body туда не
    добавлять.

## 12. Тестовый план

Проверки должны идти на реальном PostgreSQL, а не только на mocks.

### Схема и persistence

- migration создаёт `task_comments`, все FK и индексы;
- удаление Task удаляет comments, удаление Run/Review корректно обнуляет
  nullable links, удаление агента не нарушает author audit;
- finding link нельзя создать без `review_id`, а review/finding/run другой
  задачи нельзя связать с comment;
- комментарии одной задачи читаются по `(created_at,id)` без offset;
- cursor page при вставке нового комментария между страницами не пропускает и
  не дублирует уже выданные строки.

### API и authorization

- создание REST и MCP возвращает одинаковую структуру Comment;
- caller с `tasks:read` читает комментарии только своей project allowlist;
- без `tasks:read` body не выдаётся через task_get/list/event_list;
- caller без `tasks:comment` не может создать comment;
- `tasks:create` без `tasks:comment` не получает comment write автоматически;
- reviewer scope без `tasks:comment` не получает comment write автоматически;
- нельзя подменить `author_id`, создать comment в чужой Task или привязать
  cross-project run/review/finding;
- authorization failure не раскрывает существование чужого comment/body.

### Идемпотентность и races

- повтор с тем же key/payload возвращает один comment и один event;
- тот же key с другим body или links возвращает `idempotency_conflict`;
- concurrent identical requests после потери ответа создают одну строку;
- одинаковый key через REST/MCP имеет согласованный replay behavior;
- API restart не ломает replay сохранённого response;
- два concurrent insert на последнем слоте cap не превышают 10 000;
- rollback comment transaction не оставляет event, а rollback event не оставляет
  comment.

### Events и security

- `task.commented` появляется ровно один раз и содержит ID/links, но не body;
- `event_list` возвращает metadata только в разрешённом project;
- observer view/outbox не содержит body, token, credentials или excerpt;
- body не попадает в application logs и diagnostic error response;
- `task.commented` не меняет Task status, Run ownership, fencing или review.

### Limits и read models

- empty/whitespace-only body отклоняется;
- body ровно на границе лимита проходит, следующий byte отклоняется;
- request body limit применяется до decode в обоих transports;
- per-task cap возвращает стабильный `comments_limit_reached`;
- `task_get` bounded preview и standalone list используют одинаковую сортировку,
  cursor и авторизацию;
- REST/MCP `task_get` возвращают одинаковые comments и
  `comments_next_cursor`;
- существующие `reviews`, `last_review`, findings, claim, handoff и
  `task.reviewed` не изменяют семантику.

## 13. Открытые вопросы координатору

1. **Нужен ли conversation в TaskMesh сейчас?** Какие два первых сценария
   требуют сохранения body именно в TaskMesh, а не во внешнем inbox/observer?
2. **Scope.** Подтверждается ли новый `tasks:comment`, или владелец сознательно
   хочет дать write через существующий `tasks:create`? В первом варианте
   reviewer должен получить grant отдельно.
3. **Права на ссылки.** Может ли любой project commenter ссылаться на любой
   исторический Run/Review, или `run_id` разрешён только его автору, а
   `review_id` — reviewer/worker участникам?
4. **Удаление Review/Run.** При административном удалении достаточно ли
   `SET NULL` для ссылок с сохранением body, или links должны быть `RESTRICT`?
5. **Pagination в task_get.** Подтверждается ли bounded preview по умолчанию
   50, либо `task_get` должен возвращать comments только при явно переданном
   `comments_limit`? Каноническим остаётся отдельный cursor endpoint.
6. **Cross-transport replay.** Должен ли один `request_key` с тем же payload
   replay-иться после смены REST ↔ MCP, или действующая policy намеренно
   различает transport fingerprint?
7. **Observer.** Нужны ли уведомления о `task.commented` уже в первой версии,
   или observer только игнорирует этот metadata event до отдельного решения?
8. **Limits.** Приемлемы ли defaults 16 KiB на body и 10 000 comments на Task,
   либо deployment требует иные значения/проектный budget?
9. **Moderation/legal erase.** Есть ли требование редактировать или удалять
   комментарии? Без него immutable MVP предпочтительнее soft delete.

## 14. Рекомендация

**Отложить реализацию `task_comments` до подтверждения конкретных conversation
сценариев, scope `tasks:comment` и политики observer; при таком подтверждении
реализовать описанный вариант, а не использовать `Task.context` или findings.**
