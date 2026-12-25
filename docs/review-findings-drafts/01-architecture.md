# Архитектура доставки findings после `changes_requested`

Статус документа: проектное предложение, без изменения протокола и без реализации.

## Проблема и доказательства

### Нормативный контекст

`Review` уже является immutable record. По §26.2 у него есть `id`, `task_id`, `run_id`, `task_revision`, `head_commit`, `reviewer_id`, `decision`, `summary`, `findings` и `created_at`; finding содержит `id`, `severity`, optional `path`/`line`, `body` и `required` (`docs/SPEC.md:1105-1121`). `REWORK-001` сохраняет Review и прежний Git ref, а `REWORK-002` связывает следующий Run с `continuation_of`, `review_id` и прежним `head_commit` (`docs/SPEC.md:1123-1144`).

Следовательно, замечания должны читаться из Review, а не превращаться в изменение task brief. Если меняются только ошибки, требования остаются той же revision (`docs/SPEC.md:1142-1144`). Временное добавление findings в `instructions` с переходом revision `5 -> 6` нарушает именно этот инвариант: оно меняет immutable task content вместо публикации существующего Review.

### Фактическая модель данных

- Домен уже имеет `Review` и `ReviewFinding` с нужными типами и JSON-полями (`internal/domain/model.go:218-249`). `Task` и `Run` содержат revision/snapshot, а Run уже имеет `ContinuationOf` и `ReviewID` (`internal/domain/model.go:5-60`).
- Review и findings атомарно сохраняются в `task_reviews` и `review_findings` (`internal/store/postgres/reviewstore/reviewstore.go:27-77`). `ByID`, `ByRun` и `ByTaskTx` читают findings вместе с Review (`internal/store/postgres/reviewstore/reviewstore.go:80-149`). То есть проблема не в отсутствии хранения, а в отсутствии публичного read path.
- `BuildContinuation` действительно загружает findings и формирует `Continuation.Findings` (`internal/service/githandoff/continuation.go:13-32`, `internal/service/githandoff/continuation.go:38-85`). Однако в production claim вызывается не `BuildContinuation`: `allocate` вызывает собственный `continuation`, который возвращает только `*RunID` и `*ReviewID` (`internal/service/claim/service.go:746-800`, `internal/service/claim/service.go:809-834`). Это мёртвый/неподключённый путь доставки, а не доступный worker read model.

### Подтверждённые и опровергнутые дыры доставки

1. **`task_get` не возвращает `reviews`/findings — подтверждено.** MCP handler возвращает только `task`, `diagnostics`, `dependencies` и `runs` (`internal/mcpserver/server.go:162-190`). REST `GET /v1/tasks/{id}` использует тот же состав (`internal/httpapi/handlers.go:379-415`); отдельного вызова `reviewstore.ByTask` в service read path нет. При этом оба endpoint имеют только обычную project read authorization через `Tasks.Get` (`internal/service/tasks/service.go:397-411`). Worker может читать задачу, но не её Review.
2. **Claim continuation не содержит findings — подтверждено.** `claim.Result` ограничен `claimed`, `task`, `run`, `handoff` и `reason` (`internal/service/claim/service.go:90-102`). `continuation()` возвращает только идентификаторы (`internal/service/claim/service.go:813-834`), а `allocate` записывает эти идентификаторы в Run (`internal/service/claim/service.go:762-788`). Ни REST `POST /v1/claims` (`internal/httpapi/handlers.go:790-835`), ни MCP `task_claim` (`internal/mcpserver/server.go:295-335`) не добавляют другой блок.
3. **Событие `task.reviewed` не содержит findings — подтверждено.** Review command публикует только `decision`, `review_id`, `head`, `revision`, `status` (`internal/service/commands/service.go:335-347`). `eventstore` действительно знает тип `task.reviewed` (`internal/store/postgres/eventstore/eventstore.go:45-57`), а REST/MCP читают один и тот же event stream (`internal/service/runs/service.go:391-424`, `internal/httpapi/handlers.go:1384-1412`, `internal/mcpserver/server.go:664-685`). Поэтому polling по событию не может восстановить текст findings.
4. **`task.reviewed` дополнительно перегружен — подтверждено.** При `complete` задачи с required review тот же тип события создаётся ещё до Review action (`internal/service/runs/terminal.go:142-165`). В этом первом событии Review record ещё отсутствует. Для consumer'а следует различать `review_id != null` (фактический review) и событие о передаче результата на review.
5. **`run_git_handoff_get` для Run без Git handoff теряет даже review read model — подтверждено.** `PrepareRunHandoff` возвращает пустой результат, если у Task нет `GitProfileID` (`internal/service/githandoff/service.go:125-135`), а `HandoffForRun` немедленно возвращает `git_result_required`, не доходя до `reviewOf` (`internal/service/githandoff/continuation.go:139-152`). REST и MCP вызывают один service method (`internal/httpapi/handlers.go:1178-1191`, `internal/mcpserver/server.go:541-550`). Это ровно наблюдаемый случай задачи без Git-профиля.
6. **Для Git Run findings частично доступны — полное утверждение о потере неверно.** При наличии handoff `HandoffForRun` читает Review и присваивает `handoff.Findings` (`internal/service/githandoff/continuation.go:186-195`). Но поле не имеет `json:"findings"` (`internal/service/githandoff/continuation.go:131-136`), поэтому стандартная JSON сериализация выдаёт `Findings`, тогда как вложенный `Review.Findings` сериализуется как `findings`. Это несовместимая форма для клиента, если он читает top-level поле по MCP-008. Кроме того, этот path не помогает non-Git Run.
7. **Идемпотентность Review уже сохраняет findings — подтверждено.** Review response содержит полный `Review` (`internal/service/commands/service.go:198-204`), а повтор request key возвращает сохранённый response до новых state checks (`internal/service/commands/service.go:230-253`). Потеря ответа reviewer не является основанием копировать findings в instructions.
8. **Есть отдельный revision-риск, который нужно исправить проектно — подтверждено по коду.** `Review` сначала сохраняет `Review.TaskRevision = task.Revision` (`internal/service/commands/service.go:298-308`), затем применяет state transition через общий `tasks.Update` (`internal/service/commands/service.go:314-330`), а `taskstore.Update` безусловно делает `revision = revision + 1` (`internal/store/postgres/taskstore/taskstore.go:120-170`). Это может сделать текущую Task revision отличной от проверенной даже без изменения acceptance criteria. Предложенная read-модель не должна маскировать эту проблему: findings всегда привязаны к `Review.TaskRevision`, а координатору нужно отдельно решить, какие state transitions меняют content revision.

## Целевая read-модель

Каноническая сущность остаётся `Review`; новые блоки являются проекциями, а не новыми mutable копиями. Используются существующие типы `ReviewID`, `TaskID`, `RunID`, `AgentID`, `ReviewDecision`, `ReviewFinding` и `time.Time`.

### `task_get`

REST `GET /v1/tasks/{id}` и MCP `task_get` должны возвращать одинаковый envelope с прежними полями и двумя новыми полями:

```json
{
  "task": { "id": "...", "revision": 5, "...": "..." },
  "diagnostics": {},
  "dependencies": [],
  "runs": [],
  "reviews": [
    {
      "id": "review-uuid",
      "task_id": "task-uuid",
      "run_id": "run-uuid",
      "task_revision": 5,
      "head_commit": "full-sha",
      "reviewer_id": "agent-uuid",
      "decision": "changes_requested",
      "summary": "...",
      "findings": [
        {
          "id": "finding-uuid",
          "severity": "major",
          "path": "internal/foo.go",
          "line": 42,
          "body": "...",
          "required": true
        }
      ],
      "created_at": "..."
    }
  ],
  "last_review": { "...": "тот же Review" }
}
```

`reviews` — все immutable reviews задачи, newest first, с findings; `last_review` — последний Review по `(created_at DESC, id DESC)` или `null`, если Review ещё не было. `last_review` не является отдельным хранилищем. Для worker, получившего `ready` после `changes_requested`, последний Review должен быть тем Review, на который ссылается continuation. Если позже появится отдельный lifecycle resolved/open, его нельзя выводить из изменения старого Review: нужен явный новый Review или отдельное решение протокола.

Это позволяет забрать findings и для Git, и для non-Git task. Полный review history полезен для повторного review и аудита; worker должен использовать `last_review`/continuation, а не угадывать нужный finding по свободному тексту.

### `task_claim` и continuation-блок

`claim.Result` должен получить nullable поле `continuation` одного стабильного типа:

```json
{
  "continuation": {
    "continuation_of": "reviewed-run-uuid",
    "review_id": "review-uuid",
    "task_revision": 5,
    "head_commit": "reviewed-full-sha-or-empty-for-non-git",
    "summary": "review summary",
    "findings": [
      {
        "id": "finding-uuid",
        "severity": "major",
        "path": "...",
        "line": 42,
        "body": "...",
        "required": true
      }
    ]
  }
}
```

Типы: `continuation_of: RunID`, `review_id: ReviewID`, `task_revision: int64`, `head_commit: string`, `summary: string`, `findings: []ReviewFinding`. При обычном initial claim поле отсутствует или `null`; при `changes_requested` оно обязательно. `Run.continuation_of` и `Run.review_id` остаются каноническими ссылками, поэтому блок не вводит вторую связь. `head_commit` повторяет `Review.head_commit` и нужен worker без Git profile для явного контекста; пустая строка допустима только если reviewer не проверял Git result.

Блок должен строиться в той же PostgreSQL transaction, что task row lock, выбор последнего applicable `changes_requested` Review и создание Run. В отличие от текущего `continuation()` он должен вернуть не только два ID, но и snapshot Review metadata/findings. `BuildContinuation` уже показывает допустимую форму вычисления `base_commit` и findings (`internal/service/githandoff/continuation.go:44-85`), но его результат нужно подключить к application claim service либо повторить эквивалентную логику в одном общем read builder, не читать SQL из transport handlers.

REST `POST /v1/claims` и MCP `task_claim` должны возвращать этот же `claim.Result`; оба уже делегируют в общий claim service (`internal/httpapi/handlers.go:816-835`, `internal/mcpserver/server.go:320-335`). Для replay с тем же request key возвращается идентичный сохранённый JSON, включая continuation и findings: claim response сохраняется через `idem.Complete` (`internal/service/claim/service.go:220-230`). Новый Run или повторная выдача findings при retry не создаются.

### `task.reviewed` event

Для фактического Review action payload должен стать:

```json
{
  "decision": "changes_requested",
  "review_id": "review-uuid",
  "head": "full-sha-or-empty",
  "task_revision": 5,
  "revision": 5,
  "status": "ready",
  "summary": "review summary",
  "findings": [
    {
      "id": "finding-uuid",
      "severity": "major",
      "path": "...",
      "line": 42,
      "body": "...",
      "required": true
    }
  ]
}
```

`findings` — точная копия сохранённых `Review.Findings`, `task_revision` — revision, проверенная reviewer'ом. Существующий `revision` следует временно оставить для совместимости; его смысл надо зафиксировать как checked revision после устранения текущего смешения content/state revision. `review_id` служит discriminator фактического Review.

Событие, которое `complete` публикует при переводе в `review`, должно сохранить `type=task.reviewed` для совместимости, но иметь `review_id: null`, `decision: null`, `findings: []` и явный `phase: "submitted"`; фактический Review имеет `phase: "decision"`. Альтернатива — новый `task.review_requested`, но это уже изменение event vocabulary и не требуется для минимальной read-модели. Consumer MUST ждать `review_id` и `decision=changes_requested` перед обработкой findings.

События не являются единственным источником истины: при потере polling response worker делает `task_get` или `run_git_handoff_get`. At-least-once event delivery и повторное чтение не должны создавать новые finding IDs.

### `run_git_handoff_get` / REST Git handoff

MCP-008 требует общий REST/MCP read model с `findings`; transport не должен зависеть от наличия Git profile. Целевое поведение для Run без Git handoff — `200 OK` с тем же envelope и nullable Git-частью:

```json
{
  "task": { "...": "..." },
  "run": { "...": "..." },
  "profile": null,
  "handoff": null,
  "head_commit": "",
  "base_commit": "",
  "result_ref": "",
  "target_branch": "",
  "delivery": "",
  "inputs": [],
  "integration": null,
  "checks": [],
  "verification": "self_reported",
  "review": { "...": "...", "findings": [] },
  "findings": [],
  "continuation_of": null
}
```

Для Git Run заполняются существующие `profile`/`handoff` и Git fields, а `review` и lowercase `findings` заполняются одинаково. `profile` и `handoff` в публичном JSON должны быть nullable; credentials не добавляются. `run_git_handoff_get` остаётся read-only и не выделяет ref, не меняет Run и не создаёт Review.

Это меняет текущую ошибку `git_result_required` только для read endpoint. Если сохранение старого поведения окажется обязательным для клиентов, совместимый промежуточный вариант — добавить отдельный `run_review_get`, но это уже не минимальная модель из MCP-008 и требует отдельного публичного API. В любом случае findings должны быть доступны через `task_get`, claim continuation и event, поэтому отсутствие Git handoff больше не может блокировать их доставку.

## REST–MCP паритет

Паритет должен обеспечиваться общим application service и общими domain DTO, а не двумя JSON-сборщиками:

| Read point | REST | MCP | Каноническая форма |
|---|---|---|---|
| Task read | `GET /v1/tasks/{id}` | `task_get` | `task`, diagnostics, dependencies, runs, `reviews`, `last_review` |
| Claim | `POST /v1/claims` | `task_claim` | `claim.Result`, включая nullable `continuation` |
| Review event | `GET /v1/events` | `event_list` | одинаковый event `data`, включая `findings` |
| Run read model | `GET /v1/runs/{id}/git-handoff` | `run_git_handoff_get` | один `ReviewerHandoff`, nullable Git fields |

Оба transport уже используют общие services для task read, claim, events и handoff (`internal/httpapi/handlers.go:387-414`, `internal/mcpserver/server.go:170-189`, `internal/service/runs/service.go:536-552`). Нельзя считать nested `Review.findings` достаточным только для REST, если MCP выдаёт другой envelope или top-level JSON key `Findings`.

## Авторизация

- Все четыре read points требуют `ScopeTasksRead` и project authorization. Для task read это уже делает `tasks.Get` (`internal/service/tasks/service.go:401-410`), для handoff — `runs.GitHandoff` (`internal/service/runs/service.go:536-552`), для events — `runs.Events` (`internal/service/runs/service.go:395-422`).
- Claim дополнительно требует `ScopeTasksExecute`; это существующая проверка (`internal/service/claim/service.go:150-155`, `internal/service/claim/service.go:241-243`). Наличие findings не должно давать права claim или review.
- Создание/изменение Review остаётся только для `ScopeReview` (`internal/service/commands/service.go:212-220`). Worker с `tasks:execute` и `tasks:read` может читать findings проекта, но не закрывать их.
- Findings считаются project-scoped untrusted review content, а не secret. Они не должны попадать в credentials, SQL-файлы, логи или Git secrets. Отдельная авторизация на каждый finding не нужна; достаточно project boundary и read scope.

## Обратная совместимость, revision и идемпотентность

1. Новые поля `reviews`, `last_review`, `continuation`, `findings`, `task_revision` добавляются как optional/nullable для старых ответов. Existing clients, игнорирующие неизвестные JSON fields, продолжают работать.
2. В handoff следует сохранить существующие Git fields для Git tasks, исправить top-level key на canonical lowercase `findings` и оставить `review.findings` как дублирующий, но совместимый источник на переходный период. Для non-Git Run `profile`/`handoff` становятся `null`; это требует обновить клиентов, которые трактуют любой non-2xx как отсутствие review.
3. Review request key уже делает запись immutable и replayable вместе с findings (`internal/service/commands/service.go:230-253`, `internal/service/commands/service.go:298-309`). Повтор с тем же key/fingerprint возвращает тот же `review_id` и те же finding IDs; другой fingerprint даёт `idempotency_conflict`.
4. Claim request key должен replay exact response с тем же continuation block (`internal/service/claim/service.go:167-189`, `internal/service/claim/service.go:220-230`). Новый claim/new Run/new result ref не создаются.
5. GET и event reads не имеют side effects и не требуют request key. Повтор event cursor должен возвращать тот же immutable event; worker дедуплицирует по cursor/review_id/finding ID.
6. `Review.task_revision` — единственная revision, по которой reviewer проверял требования. Findings immutable и всегда ссылаются на `review_id + run_id + task_revision + head_commit`, как требует модель хранения (`docs/SPEC.md:820-832`). Нельзя переносить findings в новую Task revision, чтобы «доставить» их.
7. До реализации координатор должен решить текущую неоднозначность: общий `taskstore.Update` увеличивает `revision` при state-only transitions (`internal/store/postgres/taskstore/taskstore.go:120-170`), а `Review` вызывает его для `ready` (`internal/service/commands/service.go:314-330`). Для REWORK-002 нужна либо отдельная state-transition операция без content revision increment, либо явное разделение `content_revision` и lifecycle version с синхронным изменением SPEC. Любой вариант должен сохранить `Run.TaskRevision` и `Review.TaskRevision` проверяемыми.

## Отклонённые альтернативы

### Findings в `instructions`

Отклонено. `instructions` — immutable task brief конкретной revision; reviewer findings — результат проверки конкретного `run_id/head_commit`. Их смешение:

- нарушает REWORK-002 и меняет acceptance input после review;
- заставляет старый Run и новый worker видеть разные briefs;
- теряет `review_id`, finding IDs, reviewer, timestamp и точную привязку к SHA;
- создаёт revision bump именно в сценарии, где требования должны остаться прежними;
- не поддерживает историю нескольких reviews и повторный review.

Доставка должна ссылаться на immutable Review, а не редактировать task content.

### Findings в `task.context`

Отклонено как основной read model. `context` — произвольный JSONB task metadata (`docs/SPEC.md:199-233`), который входит в TaskSnapshot (`internal/domain/model.go:63-74`) и может быть изменён revisioned PATCH. Он не предоставляет типизированных `ReviewFinding`, immutable links, reviewer identity, decision, created_at или стабильного source of truth. Кроме того, context может содержать operational metadata, а findings должны жить в `task_reviews/review_findings`.

`context` может хранить ссылку или project-specific hint, если это когда-нибудь потребуется, но не копию findings и не обязательный канал их доставки.

### Отдельная сущность `task_comments`

Отклонено для текущего бага как избыточное решение. Комментарии не заменяют immutable Review: у них другая семантика, lifecycle, авторизация и идемпотентность; пришлось бы отдельно связывать comment с `run_id`, `task_revision`, `head_commit`, decision и required finding. Это создало бы второй источник истины и усложнило бы review parity.

`task_comments` оправдана позднее, если появятся независимые conversation features: threaded discussion, mentions, operator notes, комментарии между несколькими review cycles, attachments, moderation/retention или комментарии, не являющиеся acceptance-blocking findings. Даже тогда ReviewFinding остаётся каноническим списком обязательных замечаний, а comment может ссылаться на `review_id`/`finding_id`.

## Открытые вопросы для координатора

1. Подтвердить семантику `task_get.last_review`: это последний Review вообще или последний `changes_requested`; в предложении выбран последний Review вообще, а continuation несёт именно applicable changes-requested Review.
2. Решить, считать ли Review state transition (`review -> ready`/`done`) изменением content `revision`. Сейчас общий `taskstore.Update` увеличивает revision; это конфликтует с REWORK-002 и требует отдельного решения в SPEC/DECISIONS.
3. Разрешить ли `200 OK` для `run_git_handoff_get` без Git handoff с `profile:null`/`handoff:null`, или нужна отдельная `run_review_get` для строгой обратной совместимости с текущим `git_result_required`.
4. Зафиксировать discriminator для двух событий `task.reviewed`: оставить type и добавить `phase`, либо ввести `task.review_requested`. Без этого event consumer не отличает complete-before-review от фактического decision.
5. Нужно ли в continuation block возвращать `summary`, `reviewer_id` и `created_at`, или минимальный worker contract ограничивается `review_id`, `task_revision`, `head_commit` и findings.
6. Какой лимит размера применять к `reviews` в `task_get` и к `findings` в event/claim; при большом review history нужен pagination/read option, но он не должен менять immutable semantics.
7. Нужно ли явно формализовать `open`/`resolved` finding lifecycle для REWORK-005. В baseline достаточно latest changes-requested Review и optional resolved IDs в новом review; автоматическое закрытие findings не следует вводить.
