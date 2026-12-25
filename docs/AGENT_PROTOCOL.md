# Протокол агента TaskMesh

Документ описывает, как универсальный агент работает с TaskMesh. Он не привязан к
конкретному harness: тот же текст используется для Remote MCP, stdio MCP и
REST/OpenAPI. Никакой plugin, адаптер или wrapper не требуется.

## 0. Точки входа

Протокол одинаков для всех профилей подключения:

| Профиль | Адрес | Авторизация |
|---|---|---|
| Remote MCP | `https://<домен>/mcp` | `Authorization: Bearer <токен>` |
| stdio MCP | `taskmesh-mcp --url https://<домен>/mcp --token <токен>` | токен в аргументах или в `TASKMESH_MCP_TOKEN` |
| REST | `https://<домен>/v1/...` | `Authorization: Bearer <токен>` |

Универсальный клиент ставится в системный путь один раз на узел:

```bash
go build -o /usr/local/bin/taskmesh-mcp ./cmd/taskmesh-mcp
```

Агент с поддержкой MCP подключается к серверу через переменные окружения
`TASKMESH_MCP_URL` и `TASKMESH_MCP_TOKEN` — так токен не попадает ни в
командную строку, ни в файл конфигурации.

Контракт REST — `api/openapi.yaml`. Ошибки возвращаются с постоянным кодом из
`docs/SPEC.md`; текст сообщения может меняться, код — нет.

## 1. Идентификация

Агент работает от имени identity, созданной оператором:

```text
taskmesh-admin bootstrap --project <project> --agent <agent>
```

Токен выдаётся один раз и хранится только в виде hash. Храните токен в
environment или в конфигурации harness, но не в задачах, событиях, логах и
Git.

Remote MCP и REST используют bearer token:

```text
Authorization: Bearer <token>
```

## 2. Обязательная дисциплина request key

Каждая изменяющая команда принимает `request_key` (REST: заголовок
`X-Request-Key` или поле тела; при загрузке артефакта multipart-запросом
ключ передаётся только заголовком). Ключ делает команду идемпотентной:

- повтор с тем же ключом и тем же payload возвращает сохранённый ответ;
- повтор с тем же ключом и другим payload возвращает `idempotency_conflict`;
- потерянный ответ безопасно повторяется тем же ключом.

Используйте уникальный ключ на каждую логическую операцию. Повторять команду с
новым ключом после потери ответа опасно: команда может выполниться второй раз.

## 3. Жизненный цикл задачи

```text
task_create → task_claim → task_heartbeat → task_progress → task_complete
```

### 3.1. Создание

`task_create` принимает `title`, `instructions`, `acceptance_criteria`,
`depends_on`, `required_capabilities`, `execution_policy`, `review_policy`,
`workspace_mode`, `exclusive_resources`, `max_attempts`, `lease_seconds`,
`context`, `git_profile_id` и `base_commit`.

Задача без зависимостей сразу доступна для claim, задача с незавершёнными
зависимостями ждёт их завершения.

### 3.2. Claim

`task_claim` без `task_id` берёт следующую подходящую задачу, `task_claim` с
`task_id` берёт конкретную задачу. Если подходящей задачи нет, ответ не
является ошибкой: `claimed: false` в MCP и `204 No Content` в REST.

В MCP `request_key` обязателен для claim: claim без ключа нельзя безопасно
повторить после потери ответа.

Ответ claim содержит:

- `run_id` — идентификатор попытки;
- `fencing_token` — токен владения;
- `lease_expires_at` — срок аренды;
- `attempt` — номер попытки;
- `handoff` — Git snapshot, если у задачи есть профиль.

**Сохраните `run_id` и `fencing_token`.** Все дальнейшие команды работают с ними.

### 3.3. Heartbeat

`task_heartbeat` продлевает lease. Вызывайте его на каждом checkpoint: lease
истекает, и задачу может забрать другой агент.

### 3.4. Progress

`task_progress` пишет событие прогресса. Поле `client_event_id` делает
событие идемпотентным: повтор с тем же идентификатором не создаёт второе
событие и не расходует квоту повторно. Поле `renew_lease` продлевает lease.

### 3.5. Завершение

`task_complete` принимает `result` с `outcome`, `summary`, `checks`,
`artifacts` и, для Git-задач, `git`. Для задачи с `review_policy=required`
завершение переводит задачу в `review`, а не в `done`.

`task_fail` сообщает об ошибке. Поле `retryable` решает, получит ли задача
ещё одну попытку. `task_block` останавливает попытку и ждёт оператора,
`task_release` возвращает задачу в очередь без расхода бюджета попыток.

Для Git-задачи отчёт о падении MAY содержать optional-блок `salvaged`:
`base_commit`, `head_commit`, `result_ref`, `delivery` (`remote` или
`bundle`) и `bundle_artifact_id` для bundle. Блок сообщает, что работа
сбойной попытки опубликована под её `result_ref`, но не делает результат
принятым: прогон остаётся `failed`, задача получает следующую попытку по
обычным правилам, review не создаётся, бюджет попыток расходуется как при
обычном сбое. Клиент без блока работает как раньше.

## 4. Владение результатом

Результат, сообщённый универсальным клиентом, является `self_reported`.
Сервер проверяет структуру, но не может проверить fetchability, ancestry и
checks коммита. Проверку выполняет reviewer или CI.

## 5. Workspace binding

Задача с `workspace_mode=read` или `write` требует binding:

```json
{"host_id": "local-machine", "workspace_id": "/home/user/work/project-a"}
```

Без binding claim возвращает `workspace_required`. Binding advisory: сервер
координирует доступ через PostgreSQL, но не может проверить реальный cwd,
symlink или файловые операции закрытого desktop harness.

## 6. Git handoff

Для задачи с `git_profile_id` claim возвращает `handoff`:

- `source_remote`, `result_remote`, `target_branch` — из профиля проекта;
- `base_commit` — базовый коммит снимка;
- `result_ref` — уникальная ref, выданная сервером именно для этого run.

Правила:

- публикуйте только выданную `result_ref`;
- каждая новая попытка получает новую ref;
- `head_commit` и `base_commit` — полные 40-символьные SHA;
- не меняйте remote на адрес вне allowlist профиля;
- при отсутствии push access используйте `delivery=bundle` и передайте
  self-contained bundle как artifact того же run.

Команда `run_git_handoff_get` возвращает тот же публичный read model без
credentials: reviewer фетчит ref своими credentials.

Несколько Git-зависимостей требуют зарегистрированного integration manifest
через revisioned PATCH; иначе claim возвращает `integration_commit_required`.
Сервер не выбирает порядок слияния и не выполняет merge.

## 7. Возврат на доработку

Review с `changes_requested` переводит задачу в `ready`, сохраняет findings и
предпочитает автора проверенного run. Новый run создаётся обычным claim и
содержит `continuation_of` и `review_id`. Review с `approved` переводит задачу
в `done`; merge при этом не выполняется.

## 8. Чтение findings после review

После `changes_requested` не редактируйте `instructions`, `acceptance_criteria`,
`context` или `task_snapshot`, чтобы передать findings. Они находятся в
каноническом immutable `Review` и доступны через read-модели:

1. Вызовите `task_get`. Ответ содержит `reviews[]` в порядке newest-first и
   `last_review` (последний Review любого `decision`, либо `null`). По
   умолчанию `reviews[]` обрезан до 100 новейших Review; `last_review` при
   этом всегда полный последний Review. Для более длинной истории передайте
   `reviews_limit` от 1 до 500. Для
   `changes_requested` прочитайте `review_id`, `task_revision`, `head_commit`,
   `summary` и полный массив `findings`. Повторный Review может закрыть findings предыдущего `changes_requested` Review, передав их id в `resolved_finding_ids` (FIND-014); закрытые id видны только в самом этом Review через `task_get`, а не в continuation.
2. Выполните `task_claim` для continuation. Ответ continuation содержит
   `review_id`, `continuation_of`, `task_revision`, `head_commit`, `summary` и
   `findings`; `head_commit` равен проверенному head или `null` для non-Git.
   Блок также содержит `content_revision` — алиас `task_revision`.
   `task_revision` блока — исторический content token Review: после
   content PATCH текущий `content_revision` задачи может быть больше,
   и это не ошибка. Актуальное содержимое берите из `task_snapshot`
   нового Run, а не сравнивайте два номера как lifecycle revision.
3. Для polling используйте `event_list` с фильтром `task_id`/`run_id` и
   курсором. В событии `task.reviewed` фаза `phase: "decision"` означает
   фактический Review и содержит `review_id`, `summary` и `findings`.
   `phase: "submitted"` означает только передачу результата на review и
   содержит `review_id: null` и `findings: []`.
4. `run_git_handoff_get` возвращает тот же публичный read model. Даже для
   Run без Git handoff ответ успешен (`200`): `git_available: false`, Git-поля
   `null`, а связанный `review`/`findings` сохраняется. Если Review нет,
   возвращаются `findings: []`, `review_id: null`, `summary: null`.

Все эти чтения требуют `tasks:read` и членства в проекте задачи. `Review`
остаётся единственным источником истины; read-модели не становятся новыми
копиями состояния.

## 9. Обновление задачи и события

`task_update` (MCP) и `PATCH /v1/tasks/{id}` (REST) обновляют задачу.
Обязательны `expected_revision` и `request_key`. Содержательный PATCH
в `running` или `review` отклоняется с `invalid_state`.

У задачи два номера, их нельзя смешивать:

- `revision` — lifecycle version и optimistic-concurrency token. Именно
  его передавайте как `expected_revision`. Он растёт на каждом изменении
  строки, включая claim/complete/review.
- `content_revision` — идентичность содержимого. Он растёт только на
  содержательном PATCH и не меняется на state-переходах. `task_snapshot`
  Run и `task_review.task_revision` ссылаются на content revision;
  lifecycle revision в `task_review` не принимается.

`event_list` (MCP) и `GET /v1/events` (REST) читают поток событий по курсору:
`after` — последний полученный cursor, `task_id` и `run_id` — фильтры.
Курсор растёт монотонно, поэтому событие нельзя получить дважды и нельзя
пропустить.

## 9. Артефакты

`artifact_put` (MCP) принимает `name`, `media_type`, base64 `content`,
`sha256` и `request_key` и сохраняет артефакт атомарно в состоянии
`finalized`. `artifact_get` возвращает метаданные и base64 content.

MCP-профиль ограничивает размер артефакта (по умолчанию 256 КиБ). Большие
артефакты передаются через HTTP-профиль (`POST /v1/runs/{id}/artifacts` с
multipart) и требуют capability `http`. Если контент не помещается в лимит
MCP, сервер возвращает `artifact_too_large` вместе с метаданными и не
утверждает, что MCP-клиент способен скачать файл по HTTP.

Агент, загружающий артефакт по REST, обязан передавать `X-Request-Key`.
Загрузка без ключа отклоняется с `invalid_request` и не создаёт артефакт.
Повтор с тем же ключом и тем же содержимым (имя, media type, размер,
`sha256`, run) возвращает тот же finalized-артефакт и не создаёт второй файл
или событие; другой payload или другой run с тем же ключом возвращают
`idempotency_conflict`. Новый ключ используется только для новой загрузки.

Агент, вызывающий `artifact_put` (MCP), обязан передавать непустой
`request_key`: вызов без него отклоняется с `invalid_request`. Повтор с тем
же ключом и тем же содержимым (имя, media type, размер, `sha256`, run)
возвращает тот же артефакт; тот же ключ с другим содержимым или для другого
run возвращает `idempotency_conflict`.

Finalized-артефакт повтор возвращает только если финализация возможна: если
первый ответ потерян на шаге `Finalize`, артефакт остался staged, а Run уже не
активен или принадлежит другому агенту, повтор завершается `invalid_state` или
`forbidden`.

## 9.1. Комментарии задачи

Комментарии — короткие неизменяемые сообщения по задаче (`task_comment_create`, REST `POST /v1/tasks/{id}/comments`). Они не меняют статус задачи, run или review и не заменяют `task_progress`, результат run или findings.

- Создание требует scope `tasks:comment` и членства в проекте задачи; `tasks:create` и `review` сами по себе писать комментарии не могут. Чтение требует `tasks:read`.
- `request_key` обязателен. Повтор с тем же ключом и payload — через REST или MCP — возвращает тот же комментарий и не создаёт второй; другой payload с тем же ключом — `idempotency_conflict`.
- Автор всегда серверный. Аргументы `author_id`, `id` и `created_at` при создании запрещены и отклоняются с `invalid_request`.
- `run_id`, `review_id`, `finding_id` необязательны. Любой project commenter может сослаться на run/review/finding той же задачи; `finding_id` требует `review_id` и finding именно этого review. Ссылка на чужую задачу отклоняется с `invalid_request`.
- `body` — до 16 KiB UTF-8 и не пустой/whitespace-only. На задачу — не более 10 000 комментариев (`comments_limit_reached`). Редактирования и удаления нет. Не помещайте секреты в комментарии.
- Событие `task.commented` приходит через `event_list`, но содержит только id и ссылки, без тела. Тело читайте `task_comments_list` (REST `GET /v1/tasks/{id}/comments`) с opaque cursor, newest first.
- `task_get` содержит bounded preview `comments` и `comments_next_cursor`: по умолчанию 50, `comments_limit` от 0 до 100 (`0` подавляет preview). Полная история — отдельный list выше.

## 10. Что делать при ошибке

| Код | Что делать |
|---|---|
| `lease_lost` | Возможность владения потеряна: не сдавайте результат, возьмите задачу заново |
| `stale_fencing_token` | Токен устарел: используйте текущий `fencing_token` |
| `no_active_run` | У задачи нет активного run: возможно, её уже завершили |
| `idempotency_conflict` | Ключ использован с другим payload: используйте новый ключ |
| `revision_conflict` | Задача изменилась: перечитайте её и повторите PATCH |
| `task_not_claimable` | Задача занята или недоступна: возьмите другую |
| `dependencies_unsatisfied` | Зависимости ещё не выполнены |
| `workspace_busy`, `resource_busy` | Ресурс занят: попробуйте позже |
| `attempts_exhausted` | Бюджет попыток исчерпан: нужен `requeue` оператора |
| `payload_too_large`, `artifact_too_large` | Уменьшите размер: MCP имеет меньший лимит |
| `comments_limit_reached` | На задаче уже 10 000 комментариев: новые отклоняются |

Потеря ответа не означает потерю работы: повторите команду с тем же
`request_key` и проверьте владение через `task_heartbeat`.

## Наблюдение за managed-задачей

Managed-задача выполняется remote runner'ом: claim, heartbeat, работа, commit
и результат. Агент, который поставил задачу, не участвует в этом цикле и
не должен ждать его синхронно.

| Что | Как |
|---|---|
| постановка | `task_create` → сразу `task_id` |
| снимок состояния | `task_get` — возвращается сразу, это snapshot, а не long-poll |
| поток событий | `event_list` с курсором (`after`) и `task_id` |
| терминальное состояние | `task.completed` / `task.failed` в событиях |

Синхронное ожидание завершения managed-задачи в основной сессии запрещено:
оно занимает сессию на всё время работы задачи. Мониторинг — отдельный
процесс (automation или фоновая проверка), который будит агента только на
терминальном состоянии.

## 11. Ограничения протокола

- Выполнение `at-least-once`: задача может быть выполнена повторно.
- Одновременно активен максимум один run на задачу.
- MCP connection и открытый сокет не доказывают живость harness.
- Сервер не останавливает процессы универсального клиента.
- Секреты не попадают в задачи, события, логи, artifacts и Git.
