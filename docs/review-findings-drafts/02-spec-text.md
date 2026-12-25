# Проект нормативных требований: доступ к findings review

Статус документа: предложение текста для `docs/SPEC.md`. Этот файл не является частью действующей спецификации и не изменяет `SPEC.md`, `DECISIONS.md` или `AGENT_PROTOCOL.md`.

## 1. Выбранная серия требований

Предлагается ввести новую серию **FIND-xxx**. Findings являются самостоятельной read-моделью immutable `Review`, которая пересекает разделы review, claim, events, Git handoff и authorization. Поэтому добавление требований в существующие `REWORK-xxx` или `MCP-xxx` смешало бы инвариант хранения с деталями конкретного транспорта. `REWORK-002`, `MCP-008` и связанные требования предлагается уточнить ссылками на FIND-xxx, сохранив их стабильные идентификаторы.

Нормативные слова **MUST**, **MUST NOT**, **SHOULD** и **MAY** имеют значение из §1 `SPEC.md`.

## 2. Предлагаемые требования

### FIND-001. Единственный канонический источник findings

`Review` является единственным каноническим источником findings. Finding MUST быть сохранён внутри immutable `Review` и иметь stable `id`; как минимум сохраняются `severity`, optional `path`, optional `line`, `body` и `required` согласно §26.2.

После создания `Review` сервер MUST NOT изменять, удалять, переупорядочивать с изменением идентичности или перезаписывать его findings. Закрытие finding в последующем review создаёт новый Review или связывается с новым review cycle; оно MUST NOT изменять findings предыдущего Review.

### FIND-002. Снимок Review и task revision

`Review.task_revision` MUST быть revision требований, по которой был выполнен `Review.run_id`. `changes_requested` MUST NOT создавать новую Task revision и MUST NOT изменять `Task.instructions`, `Task.acceptance_criteria`, `Task.context` или иное содержимое этой revision.

При обычной доработке по `changes_requested` новый Run MUST получить тот же `task_revision`, что и Review, и тот же содержательный `task_snapshot`. Исключения для run-specific полей (`run_id`, lease, fencing, ownership, `continuation_of`, `review_id`, новый `result_ref` и иные поля попытки) не считаются изменением требований.

Изменение требований выполняется отдельным revisioned `PATCH` с `expected_revision`; такой PATCH не является способом передать findings и не должен маскироваться под review rework.

### FIND-003. Findings в `task_get`

Read model `task_get` — REST `GET /v1/tasks/{id}` и MCP `task_get` — MUST возвращать findings через read-only review projection. Projection MUST содержать:

- `reviews` — immutable Review records или их полный публичный read projection, новейшие first либо в другом явно документированном стабильном порядке;
- `last_review` — последний Review для Task либо `null`, если Review отсутствует.

`last_review` MUST быть тем же Review, который присутствует в `reviews`, а не отдельной копией с собственными findings. Каждая запись `reviews` MUST сохранять `review_id`, `task_id`, `run_id`, `task_revision`, `head_commit` (если он был у результата), `reviewer_id`, `decision`, `summary`, `findings` и `created_at`.

Для `decision=approved` поле `findings` MUST присутствовать как массив; пустой массив означает отсутствие замечаний. Для `decision=changes_requested` поле `findings` MUST содержать findings, переданные в immutable Review.

### FIND-004. Findings в continuation claim

Если `task_claim` создаёт Run как continuation после `changes_requested`, response MUST содержать additive-блок `continuation` с `review_id`, `continuation_of`, `task_revision`, `reviewed_head_commit`, `summary` и immutable `findings` исходного `Review`.

`continuation.task_revision` MUST совпадать с `Review.task_revision` и с `Run.task_revision`. `continuation.reviewed_head_commit` MUST совпадать с `head_commit` проверенного Run, если Git head существовал. Блок MUST быть read-only представлением Review: claim MUST NOT создавать копию findings в Task или новую revision.

Для initial claim, takeover, retry, не связанного с review, и claim задачи без findings сервер MAY не возвращать `continuation`; если блок возвращён, `findings` MUST быть массивом. Отсутствие блока не должно менять обычные claim semantics.

### FIND-005. Findings в `event_list`

При успешном `task_review` сервер MUST атомарно создать immutable Review и audit event типа `task.reviewed`. Event MUST содержать `review_id`, `task_id`, `run_id`, `task_revision`, `decision`, `summary` и полный массив `findings` из созданного Review; для Git-результата SHOULD содержать `head_commit`.

`event_list` — MCP `event_list` и REST `GET /v1/events` — MUST возвращать эти поля без дополнительного запроса к worker или reviewer. Поля события являются снимком Review и MUST NOT изменяться при последующих review actions. Cursor, фильтры `task_id` и `run_id`, порядок и at-least-once semantics остаются общими для REST и MCP.

Историческое событие, созданное до публикации этого требования, MAY не содержать новых полей. Такое событие MUST оставаться читаемым; клиент может получить полный immutable Review через `task_get`.

### FIND-006. Findings в Git handoff при наличии handoff

`GET /v1/runs/{id}/git-handoff` и MCP `run_git_handoff_get` MUST возвращать один и тот же read model. Если Run связан с Review, модель MUST содержать `review_id`, `summary` и полный `findings` соответствующего immutable Review, а также `continuation_of` при его наличии.

При этом Git-поля (`source_remote`, `result_remote`, `target_branch`, `base_commit`, `head_commit`, `result_ref`, `delivery`, `bundle_artifact_id`) возвращаются по существующим правилам §26 и MCP-008. Credentials MUST NOT возвращаться.

### FIND-007. Git handoff отсутствует — findings не теряются

Отсутствие `git_profile_id`, `run_git_results` или иного Git handoff MUST NOT быть причиной потери findings и MUST NOT превращать доступный Review в `not_found`, пустой Review или транспортную ошибку.

Если запрошенный Run существует и caller имеет project-read authorization, `run_git_handoff_get` / `GET /v1/runs/{id}/git-handoff` MUST вернуть успешный read model с `git_handoff`/Git-полями в значении `null` либо с явным documented `git_available=false`, но с `review_id`, `summary` и `findings` по связанному Review. Если Review для Run отсутствует, `findings` MUST быть пустым массивом, а `review_id` и `summary` — `null`.

Наличие или отсутствие Git handoff не меняет связность `Review.run_id`, `Review.task_revision` и `Review.head_commit`; для non-Git результата `head_commit` является `null`.

### FIND-008. REST/MCP parity

REST и MCP MUST использовать одну domain command и одну read-model projection для `task_get`, `task_claim`, `event_list` и Git handoff. Транспорт MUST NOT добавлять, скрывать, преобразовывать или повторно вычислять findings отдельно от другого транспорта.

Минимальный parity mapping:

| REST | MCP | Обязательная read-модель |
|---|---|---|
| `GET /v1/tasks/{id}` | `task_get` | `reviews`, `last_review` |
| `POST /v1/claims` | `task_claim` | `continuation.findings` для rework claim |
| `GET /v1/events` | `event_list` | `task.reviewed` с `summary` и `findings` |
| `GET /v1/runs/{id}/git-handoff` | `run_git_handoff_get` | `review_id`, `summary`, `findings`, Git-поля или explicit отсутствующие Git-поля |

Различие JSON-обёртки, HTTP status и MCP transport envelope не должно менять domain payload и authorization result.

### FIND-009. Authorization project-read

Каждое чтение findings через `task_get`, `event_list`, continuation claim или Git handoff MUST проверять project-read authorization для `Task.project_id`. Проверка MUST выполняться через ту же project allowlist policy, что и чтение Task; reviewer identity и harness name сами по себе не являются разрешением.

`review` scope разрешает создавать review action только по существующим правилам RESULT-006. Он не заменяет project-read для чтения findings, если token явно не содержит оба scope или эквивалентную объединённую capability. REST и MCP MUST возвращать одинаковый authorization result (`forbidden` или `project_forbidden`) и не раскрывать findings запрещённого проекта.

При проверке `run_git_handoff_get` сервер MUST сначала разрешить project по `run_id → task_id → project_id`, а затем применить project-read policy. Отсутствие Git handoff не должно использоваться для обхода этой проверки.

### FIND-010. Запрет дублирования findings в instructions

Review action MUST хранить findings только в immutable Review и MUST NOT добавлять, подставлять или копировать их в `Task.instructions`, `acceptance_criteria`, `context`, `task_snapshot` или иное поле требований.

При claim continuation `instructions` и `task_snapshot` MUST оставаться snapshot исходной Task revision. Агент получает findings через `continuation`, `task_get`, `event_list` или Git handoff read model. Повторное представление findings в этих read-моделях является projection одного Review и не является записью findings в Task.

Клиентская инструкция MAY ссылаться на `review_id` и просить агент прочитать continuation block; автоматическое редактирование инструкции для вставки текста findings запрещено. Если оператор намеренно меняет `instructions`, он обязан использовать обычный revisioned PATCH, а результат является новой Task revision, а не rework текущего Review.

### FIND-011. Обратная совместимость response

Новые `reviews`, `last_review`, `continuation` и поля `task.reviewed`/Git handoff являются additive response fields. Их добавление MUST NOT:

- менять обязательные request fields уже существующих команд;
- требовать `include_findings` от старого клиента;
- менять request-key fingerprint, status transition, cursor semantics или существующие error codes;
- удалять, переименовывать или менять смысл существующих полей.

Старый клиент, который не знает новые поля, MAY продолжать обычный lifecycle, но не получает findings, пока не начнёт читать соответствующие поля. Клиенты MUST игнорировать неизвестные response fields и неизвестные event payload fields в рамках документированного versioned API. Сервер MUST сохранять прежнее поведение для claim без continuation и для событий, не связанных с review.

### FIND-012. Идемпотентность и согласованность read-моделей

Повтор `task_review` с теми же identity, request key и payload MUST возвращать тот же Review, те же findings и тот же event result; повтор не создаёт второй Review, не дублирует findings и не создаёт второй `task.reviewed` event.

Создание Review, переход Task при `changes_requested`, публикация `task.reviewed` и сохранение idempotency response MUST выполняться в одной task-row transaction согласно RESULT-006 и IDEM-001. Все read-модели MUST читать из сохранённого Review, а не из transient request body или mutable Task instructions.

## 3. Таблица полей read-моделей

В таблице `required` означает обязательность для соответствующего случая; `nullable` означает, что поле присутствует, но имеет `null` при отсутствии применимого объекта. Имена полей являются предложенными публичными именами API.

| Read model | Поле | Тип/значение | Обязательность | Источник и инвариант |
|---|---|---|---|---|
| `ReviewView` | `review_id` | UUID | required | `Review.id`, immutable |
| `ReviewView` | `task_id` | UUID | required | Task, к которой относится review |
| `ReviewView` | `run_id` | UUID | required | Проверенный Run |
| `ReviewView` | `task_revision` | integer | required | Revision, проверенная reviewer; не меняется |
| `ReviewView` | `head_commit` | full SHA или `null` | required | Git head результата; `null` для non-Git |
| `ReviewView` | `reviewer_id` | agent identity | required | Автор Review; secrets не включаются |
| `ReviewView` | `decision` | `approved` / `changes_requested` | required | Immutable decision |
| `ReviewView` | `summary` | string | required | Immutable review summary |
| `ReviewView` | `findings` | array of `FindingView` | required | Полный immutable список; `[]` допустим для approved |
| `ReviewView` | `created_at` | server timestamp | required | Время создания Review |
| `FindingView` | `id` | stable ID | required | Стабильный ID finding |
| `FindingView` | `severity` | documented severity | required | Severity finding |
| `FindingView` | `path` | string или `null` | nullable | Путь, если применим |
| `FindingView` | `line` | integer или `null` | nullable | Строка, если применима |
| `FindingView` | `body` | string | required | Текст замечания |
| `FindingView` | `required` | boolean | required | Обязательность исправления |
| `task_get` / Task projection | `reviews` | array of `ReviewView` | required | Все доступные caller'у Review этой Task |
| `task_get` / Task projection | `last_review` | `ReviewView` или `null` | required | Последний элемент review projection; не отдельная запись |
| `task_claim` continuation | `continuation` | object или omitted | conditional | Только claim, созданный по review rework |
| `continuation` | `review_id` | UUID | required when present | Ссылка на immutable Review |
| `continuation` | `continuation_of` | UUID | required when present | Reviewed Run; совпадает с Run field |
| `continuation` | `task_revision` | integer | required when present | Равен Review и нового Run |
| `continuation` | `reviewed_head_commit` | full SHA или `null` | required when present | Reviewed head; null для non-Git |
| `continuation` | `summary` | string | required when present | Копия read-only Review summary |
| `continuation` | `findings` | array of `FindingView` | required when present | Копия read-only Review findings |
| `task.reviewed` event payload | `review_id` | UUID | required | Созданный Review |
| `task.reviewed` event payload | `task_id`, `run_id` | UUID | required | Review target |
| `task.reviewed` event payload | `task_revision` | integer | required | Revision Review |
| `task.reviewed` event payload | `decision` | enum | required | Review decision |
| `task.reviewed` event payload | `summary` | string | required | Review summary |
| `task.reviewed` event payload | `findings` | array of `FindingView` | required | Полный immutable список |
| `task.reviewed` event payload | `head_commit` | full SHA или `null` | nullable | Git head, если применим |
| Git handoff read model | `review_id` | UUID или `null` | required | Review, связанный с Run |
| Git handoff read model | `summary` | string или `null` | required | Review summary или null без Review |
| Git handoff read model | `findings` | array of `FindingView` | required | `[]` без Review; findings Review при наличии |
| Git handoff read model | `continuation_of` | UUID или `null` | required | Run continuation link |
| Git handoff read model | `git_available` | boolean | proposed explicit marker | `false`, если Git handoff отсутствует |
| Git handoff read model | `source_remote`, `result_remote`, `target_branch` | string или `null` | nullable | Existing Git profile fields |
| Git handoff read model | `base_commit`, `head_commit` | full SHA или `null` | nullable | Existing Git result fields |
| Git handoff read model | `result_ref` | ref или `null` | nullable | Server-issued ref |
| Git handoff read model | `delivery` | `remote` / `bundle` / `null` | nullable | Existing delivery field |
| Git handoff read model | `bundle_artifact_id` | UUID или `null` | nullable | Bundle artifact only |

`continuation.findings` и Git handoff `findings` не являются дополнительными хранилищами. Они MUST сериализоваться из того же immutable Review, что и `task_get.reviews[*].findings` и event payload.

## 4. Предлагаемые точные правки в `docs/SPEC.md`

Ниже перечислены места вставки. Сам `SPEC.md` этим документом не изменяется.

### 4.1. §10 «Модель Run» и read model `task_get`

Сразу после абзаца, начинающегося с `Read model task_get`, вставить:

> `task_get` MUST возвращать read-only review projection `reviews` и `last_review`. Поля и инварианты projection определены требованиями FIND-003 и таблицей read-моделей в draft `02-spec-text.md`. Findings читаются из immutable Review и MUST NOT выводиться из `Task.instructions`.

### 4.2. §18 «Результат и review» после RESULT-006

Вставить FIND-001, FIND-003, FIND-010, FIND-011 и FIND-012. В RESULT-006 заменить последнее предложение на:

> `changes_requested` дополнительно принимает findings и assignment policy из §26; findings сохраняются только в immutable Review и публикуются через read-модели FIND-003—FIND-008.

### 4.3. §21 «MCP contract» после MCP-008

Сразу после текущего текста MCP-008 вставить FIND-008 и следующую норму:

> REST `GET /v1/tasks/{id}`, `POST /v1/claims`, `GET /v1/events` и `GET /v1/runs/{id}/git-handoff` и соответствующие MCP tools MUST возвращать один domain payload по FIND-008. `run_git_handoff_get` MUST сохранять findings даже при отсутствии Git handoff по FIND-007.

Текущий текст MCP-008 дополнить предложением:

> Если Run не имеет Git handoff, Git-поля являются `null` или явно помечены как недоступные, но `review_id`, `summary` и `findings` возвращаются по FIND-007.

### 4.4. §23 «Authentication и authorization» после SEC-004

Вставить FIND-009. В список SEC-002 добавить явно именованный scope:

> `project-read` — чтение Task, Run, Review projections, events и read-only Git handoff в разрешённых проектах.

Сохранить отдельный `review` scope для review action; не считать имя harness или наличие Git handoff authorization evidence.

### 4.5. §25 «Events, logs и artifacts» после общего списка событий

Вставить FIND-005. Уточнить строку `Audit включает ... review ...` следующим текстом:

> Для каждого успешно созданного Review audit event `task.reviewed` MUST содержать `review_id`, `task_id`, `run_id`, `task_revision`, `decision`, `summary` и полный `findings`. Event и Review создаются в одной транзакции; findings event не редактируются.

### 4.6. §26.2 «Review record»

После таблицы Review и перед предложением `Finding содержит stable id` вставить FIND-001. После предложения `Review использует request key и task-row transaction` вставить FIND-012.

В конец §26.2 вставить:

> `Review` является каноническим источником findings. Ни `Task.instructions`, ни `Task.acceptance_criteria`, ни `Task.context` не являются хранилищем findings.

### 4.7. §26.2 после REWORK-002

В REWORK-002 заменить последний абзац на:

> Требования остаются той же revision, если reviewer только нашёл ошибки. Новый Run получает тот же `task_revision` и тот же содержательный `task_snapshot`, что и проверенный Run; findings передаются через `continuation` read model по FIND-004 и не копируются в `Task.instructions`. Изменение acceptance criteria выполняется отдельным revisioned PATCH до claim и не является review rework.

Сразу после REWORK-002 вставить FIND-002 и FIND-004. В REWORK-003 заменить перечень способов уведомления последним предложением:

> Universal agent использует `task_claim`, `task_get`, `run_git_handoff_get` и `event_list`; continuation block и event `task.reviewed` предоставляют findings без восстановления прежней LLM session.

### 4.8. §20 «REST API v1»

В описании `GET /v1/tasks/{id}` добавить `reviews` и `last_review` как части Task read model. В описании `GET /v1/runs/{id}/git-handoff` добавить:

> Endpoint возвращает Review projection по FIND-006 и не теряет findings при отсутствии Git handoff по FIND-007.

В §20 или рядом с таблицей endpoints зафиксировать, что `GET /v1/events` отдаёт `task.reviewed` payload по FIND-005.

### 4.9. §30 «Критерии приёмки MVP»

После ACC-029 добавить следующие критерии:

#### ACC-030. Review findings read parity

Для одного `changes_requested` REST и MCP `task_get` возвращают одинаковые `reviews`/`last_review`, REST и MCP `task_claim` continuation возвращают одинаковые `review_id`/`continuation_of`/`task_revision`/`summary`/`findings`, а REST и MCP `event_list` возвращают один `task.reviewed` payload и cursor sequence.

#### ACC-031. Findings без Git handoff

Для non-Git Task или Run без `run_git_results` `GET /v1/runs/{id}/git-handoff` и `run_git_handoff_get` возвращают успешный read model с `findings` соответствующего Review и явными null/`git_available=false` Git-полями. Отсутствие Git handoff не даёт `not_found` и не очищает findings.

#### ACC-032. Revision и отсутствие дублирования

После `changes_requested` новый Run имеет тот же `task_revision` и содержательный `task_snapshot`, Review остаётся immutable, а `Task.instructions` не содержит автоматически добавленных findings. Отдельный revisioned PATCH меняет revision только по обычным правилам `expected_revision`.

#### ACC-033. Project-read authorization

Caller без `project-read` не получает findings через REST или MCP ни из `task_get`, ни из continuation claim, ни из `event_list`, ни из Git handoff. Caller с разрешением на другой project не получает findings и не получает обходного ответа из-за отсутствия Git handoff.

#### ACC-034. Backward-compatible clients

Клиент, не знающий additive fields, успешно выполняет прежний lifecycle и не получает новых обязательных request parameters. Повтор review с тем же request key не создаёт второй Review/event; старые исторические события без новых полей остаются читаемыми.

## 5. Глоссарий

| Термин | Определение |
|---|---|
| `Finding` | Одно структурированное замечание reviewer с stable `id` и телом замечания |
| `Review` | Immutable запись решения reviewer, привязанная к `task_id`, `run_id`, `task_revision` и findings |
| `Review projection` | Read-only сериализация Review, возвращаемая несколькими transport endpoints |
| `Continuation` | Новый Run, созданный обычным claim после `changes_requested`, с `continuation_of` и `review_id` |
| `project-read` | Authorization scope/capability для чтения Task, Run, Review, events и Git handoff в allowlisted project |
| `Git handoff отсутствует` | Для Run нет применимого profile/result/ref или `run_git_results`; это не означает отсутствия Review |
| `Содержательный task snapshot` | Поля требований и execution parameters Task без run-specific ownership/lease/fencing полей |

## 6. Открытые вопросы

1. **Публичное имя Git null-маркера.** Выбрать один вариант для OpenAPI: `git_available: false` плюс nullable Git-поля или только nullable Git-поля. В тексте выше рекомендуется явный `git_available`, чтобы клиент отличал non-Git Run от неполного ответа.
2. **Формат Review projection.** Подтвердить, будет ли `reviews` полным массивом Review для Task или paginated projection. Если появится pagination, `last_review` должен оставаться отдельным стабильным полем.
3. **Порядок `reviews`.** Зафиксировать `created_at DESC` или `id`/cursor order; draft допускает любой документированный стабильный порядок.
4. **Legacy event migration.** Решить, требуется ли backfill старых `task.reviewed` событий. Draft не требует backfill: старые события могут не иметь новых полей, а `task_get` остаётся источником полного Review.
5. **Изменение Task после `changes_requested`.** Уточнить, разрешается ли оператору делать revisioned PATCH между review и continuation claim. Draft считает это отдельным изменением требований, не обычным rework; нужно отдельно решить, сохраняется ли `continuation` при таком PATCH или claim должен начать новый workflow без `continuation`.
6. **Границы `project-read` и `review`.** Подтвердить, должен ли `review` scope всегда включать `project-read`, либо токен reviewer обязан явно получать оба scope. Draft требует project-read для чтения findings и не выводит это автоматически из review scope.
7. **Размер findings и event limits.** Зафиксировать максимальные размеры `body`, `summary` и массива findings, чтобы event quota, API payload limit и MCP response limit были согласованы. Секреты и credentials в findings должны оставаться запрещёнными по SEC-005.
8. **Resolved finding links.** REWORK-005 допускает ссылку summary на resolved finding IDs, но публичная схема пока не определяет поле `resolved_finding_ids`. Решить, добавлять ли его в новый ReviewView; оно не должно мутировать старый Review.
