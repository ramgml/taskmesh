# Предложение: разделить content revision и lifecycle version

Статус: проектное решение для согласования. Этот файл не изменяет нормативные требования `docs/SPEC.md` и `docs/DECISIONS.md` и не является разрешением на реализацию.

## Проблема с доказательствами по коду

В текущей модели одно поле `Task.Revision` используется для двух разных задач:

1. optimistic concurrency для всей строки Task и fencing последовательности переходов;
2. идентичность содержимого, которое должен увидеть worker и которое проверяет reviewer.

Спецификация уже фиксирует обе стороны этого конфликта: `revision` растёт на state-transition (`docs/SPEC.md:204, 239`), но при `changes_requested` инструкции, criteria, context и содержательный snapshot должны оставаться неизменными (`docs/SPEC.md:1176-1190`).

Код подтверждает смешение:

- `internal/domain/model.go:8` содержит только `Task.Revision`; `TaskSnapshot` в `internal/domain/model.go:63-74` содержит только `Revision`.
- `internal/store/postgres/taskstore/taskstore.go:138-163` безусловно выполняет `revision = revision + 1` для любого `Update`, включая только state-only изменения.
- `internal/service/claim/service.go:463-468` увеличивает lifecycle revision при claim; при этом `allocate` записывает `Run.TaskRevision = task.Revision` (`internal/service/claim/service.go:804-808`) и `snapshotOf` записывает только `TaskSnapshot.Revision` (`internal/service/claim/service.go:925-935`).
- complete, fail, block и release также вызывают общий `Update` и получают новый `Revision`: `internal/service/runs/terminal.go:149-160`, `338-360`, `514-530`, `630-645`.
- review сначала сохраняет `Review.TaskRevision = task.Revision` (`internal/service/commands/service.go:298-308`), а затем общий `Update` увеличивает `Task.Revision` (`internal/service/commands/service.go:314-350`). Значит, `Review.TaskRevision` — ревизия до state-transition review, а текущая Task revision после него уже другая.
- проверка request `task_revision` в Review сравнивает его с текущей lifecycle revision (`internal/service/commands/service.go:277-302`), а не с immutable snapshot проверяемого Run.
- при continuation claim новый Run получает текущую `task.Revision` (`internal/service/claim/service.go:804-808`), а continuation block получает `Review.TaskRevision` (`internal/service/claim/service.go:888-916`). Эти числа могут различаться даже при полном совпадении содержимого.
- `taskstore.Update` проверяет `WHERE id = $1 AND revision = $2` (`internal/store/postgres/taskstore/taskstore.go:162-199`), то есть `expected_revision` — корректный lifecycle concurrency token, но он не должен быть content identity.

Смешение не является только проблемой названия. Оно создаёт два наблюдаемых дефекта:

- reviewer или клиенту приходится передавать lifecycle token, который меняется на переходах, хотя результат Run относится к snapshot содержимого;
- rework нельзя строго проверить по числовому token: новый Run должен продолжать тот же content revision, но claim неизбежно выдаёт ему следующий lifecycle revision.

`docs/OPENCODE_OBSERVER.md:259-263, 272-279` уже фактически предупреждает, что `run_task_revision` нельзя сравнивать с текущей `tasks.revision`. Это дополнительное свидетельство, что одно числовое поле не выражает нужную семантику.

## Варианты

### A. Явный `content_revision`

Добавить в Task отдельный монотонный номер содержательной версии. `revision` остаётся lifecycle version и optimistic-concurrency token. `content_revision` увеличивается только при содержательном PATCH (включая dependency/execution fields, которые входят в task brief или execution contract), а state-only transitions его не меняют. Snapshot хранит оба номера. `Review.task_revision` сохраняет старое имя wire-поля для совместимости, но после перехода означает `content_revision` проверенного Run.

Плюсы:

- можно строго выразить инвариант rework в данных, а не только в JSON-сравнении;
- `expected_revision` не меняет смысл и продолжает защищать все конкурентные переходы;
- reviewer, Run и continuation связываются с одной content identity;
- hash можно добавить позднее как дополнительную проверку, не используя его вместо version.

Минусы:

- меняются domain model, taskstore, claim/review и два transport-контракта;
- потребуется миграция и отдельная политика для уже существующих строк;
- придётся явно классифицировать поля PATCH на content и lifecycle.

### B. Статус-кво с документальной фиксацией

Оставить `revision` lifecycle version, а content identity определять только канонической сериализацией полей snapshot или hash этих полей. `Review.task_revision` считать lifecycle token, зафиксированный во время review, а не content version.

Вариант снимает необходимость миграции, но не устраняет кодовую рассинхронизацию: текущий continuation уже несёт два разных lifecycle числа, а Review проверяет текущую строку, а не snapshot Run. Для строгого требования «тот же content revision» понадобятся всё равно hash/сравнение и новые проверки. Кроме того, hash не даёт простой клиентский expected token и не обозначает намеренно созданную новую версию; изменение алгоритма канонизации меняет identity. В baseline с immutable Review это слишком неявная семантика.

### C. Только `content_hash` плюс отдельный lifecycle counter

Можно добавить hash содержимого, но не добавлять content version. Hash полезен для проверки corruption и equality, но не различает две намеренно одинаковые редакции и не позволяет однозначно привязать PATCH/Review к версии требований. Поэтому hash может быть дополнением к A, но не заменой `content_revision`.

## Выбор и обоснование

Выбирается **вариант A**: `Task.Revision` остаётся lifecycle version, а `Task.ContentRevision` становится content identity.

Это минимальное изменение модели, которое прямо выражает уже требуемый инвариант. Сохраняется действующий optimistic concurrency protocol: любой state transition по-прежнему конфликтует со старым `expected_revision`, даже если содержание не менялось. Одновременно review и continuation больше не зависят от того, сколько раз задача переходила между `ready`, `running`, `review`, `blocked` и terminal statuses.

Правило идентичности:

```text
Task.Revision       = lifecycle version / expected_revision
Task.ContentRevision = content version / TaskSnapshot.ContentRevision
Run.TaskRevision    = content revision (legacy wire name)
Review.TaskRevision = content revision (legacy wire name)
```

Новые публичные поля `content_revision` добавляются для ясности, но существующее `task_revision` не переименовывается в v1: это сохраняет REST/MCP совместимость. Внутренний код должен использовать явные имена `ContentRevision` и `TaskLifecycleRevision`, чтобы старое wire-название не продолжало смешивать смыслы.

## Модель данных и миграция

### Точная модель

`domain.Task` получает:

```go
Revision        int64 `json:"revision"`         // lifecycle version
ContentRevision int64 `json:"content_revision"` // content identity
```

Оба значения начинаются с `1` и положительны. `Revision` увеличивается на каждом успешном изменении строки, как сейчас. `ContentRevision` увеличивается только когда меняется один из content fields:

- `title`, `instructions`, `acceptance_criteria`;
- `required_capabilities`, `execution_policy`, `review_policy`, `workspace_mode`;
- `exclusive_resources`, `max_attempts`, `available_at`;
- `context`, `git_profile_id`, `base_commit`, `integration_manifest`;
- `assignment_policy`, `preferred_agent_id`, `preferred_until`, если они считаются частью assignment/execution contract.

Рекомендуемая классификация: все поля, принимаемые `tasks.UpdateRequest`, кроме `RequestKey` и `ExpectedRevision`, являются content fields. `status`, `current_run_id`, `fencing_seq`, `failed_attempts` и lock/lease data являются lifecycle/runtime fields и не увеличивают `ContentRevision`. `updated_at` никогда не является content field.

`domain.TaskSnapshot` получает:

```go
Revision        int64 `json:"revision"`          // lifecycle revision at claim
ContentRevision int64 `json:"content_revision"` // immutable content identity
```

`TaskSnapshot.ContentRevision` — каноническая проверка содержимого Run. `TaskSnapshot.Revision` сохраняется для диагностики и обратной совместимости, но не используется для проверки content equality.

`domain.Run` сохраняет `TaskRevision` как существующее wire/API поле, но его значение меняется на `Task.ContentRevision`. Внутри Run дополнительно рекомендуется поле `TaskLifecycleRevision` (JSON `task_lifecycle_revision`) для точной диагностики claim и миграции; оно должно совпадать с `TaskSnapshot.Revision`.

`domain.Review.TaskRevision` сохраняет имя и тип для v1, но означает `Run.TaskRevision`/`TaskSnapshot.ContentRevision`. В read-моделях добавляется additive `content_revision`; `task_revision` и `content_revision` должны быть равны для новых Review. Нельзя менять immutable Review после записи только ради миграции.

### PostgreSQL migration

Следующая свободная миграция — `migrations/00005_content_revision.sql`.

Up-план:

1. `ALTER TABLE tasks ADD COLUMN content_revision bigint;` без `NOT NULL`, чтобы безопасно выполнить backfill.
2. Для существующих Task установить `content_revision = revision`. Это lossless conservative mapping: до миграции система не записывала границы content revisions, поэтому каждую уже наблюдаемую lifecycle revision нельзя ретроспективно классифицировать надёжнее.
3. `ALTER TABLE tasks ALTER COLUMN content_revision SET DEFAULT 1;`, `SET NOT NULL`, добавить `tasks_content_revision_check (content_revision >= 1)`.
4. Для каждой существующей записи `task_runs` расширить JSON `task_snapshot`, добавив `content_revision`, равный существующему `task_revision`; оставить прежнее `revision` без изменения. Существующий `task_runs.task_revision` трактуется как legacy content revision по mapping `content_revision = revision`.
5. Для каждой существующей записи `task_reviews` сохранять имеющееся `task_revision` неизменным: это immutable audit record. Для новых Review оно уже будет content revision. При необходимости добавить nullable `content_revision` только как storage/read alias и заполнить им существующее `task_revision`; canonical source остаётся одним числом, а не двумя независимыми значениями.
6. Добавить проверку при чтении legacy records: старые snapshots/reviews с числами, которые не совпадают с текущим `Task.ContentRevision`, не переписываются и не считаются ошибочными — это historical content identity. Для активного continuation до миграции требуется отдельная reconciliation-проверка (см. открытые вопросы).
7. Down должен удалить constraints/default и `content_revision` только в development rollback. Для production down не поддерживается, поскольку он теряет различие семантики после записи новых данных.

Важное ограничение backfill: baseline не хранит журнал того, какие lifecycle updates были content updates. Поэтому миграция не может доказать точную историческую content lineage. Она не должна переписывать immutable `task_runs.task_snapshot`, `task_reviews` или события. Для production данных миграционный runner обязан перед commit вывести число задач с `changes_requested` continuation и число случаев, где последний Review/Run content token не совпадает с backfilled текущим token; оператор выбирает reconciliation policy. Для чистой MVP-базы mapping полностью детерминирован и не теряет данных.

После миграции новый `TaskStore.Update` должен принимать дополнительный флаг/параметр `contentChanged` (лучше typed update intent, а не bool в вызывающем коде) и атомарно выполнять:

```sql
UPDATE tasks
SET revision = revision + 1,
    content_revision = content_revision + CASE WHEN $content_changed THEN 1 ELSE 0 END,
    ...
WHERE id = $id AND revision = $expected_revision
```

Нельзя принимать клиентский `content_revision` как источник истины. Он вычисляется из diff запрошенных полей под row lock. `expected_revision` остаётся единственным concurrency precondition для PATCH и state commands.

## Потребители revision

| Потребитель (file:line) | Сейчас | После варианта A |
|---|---|---|
| `internal/domain/model.go:8` | `Task.Revision` — единственное число | `Revision` = lifecycle; добавить `ContentRevision` |
| `internal/domain/model.go:43` | `Run.TaskRevision` — snapshot revision, фактически lifecycle | Сохранить wire name, значение = content revision; добавить optional `TaskLifecycleRevision` |
| `internal/domain/model.go:63-74` | Snapshot имеет только `Revision` | Хранить `Revision` (lifecycle) и `ContentRevision` (content) |
| `internal/store/postgres/taskstore/taskstore.go:35,120-199` | Create/Update и conflict работают с `revision` | Conflict и `expected_revision` остаются по `revision`; Update получает typed content-change intent и условно инкрементирует `content_revision` |
| `internal/store/postgres/taskstore/taskstore.go:561-609` | SQL Columns/scan не знают content | Добавить `content_revision` в SELECT/RETURNING и scan |
| `internal/service/tasks/service.go:241-380` | PATCH сверяет `Task.Revision`, общий Update увеличивает его | PATCH продолжает сверять lifecycle revision; после `applyUpdate` вычислить content diff и инкрементировать оба только при content change |
| `internal/service/tasks/service.go:527-630` | Add/RemoveDependency используют общий Update | Dependency mutation — content change: оба номера увеличиваются; события содержат оба номера |
| `internal/service/tasks/propagation.go:82-95` | Dependency propagation меняет status через общий Update | State-only: инкрементировать только lifecycle; событие содержит lifecycle `revision`, content revision — additive |
| `internal/service/claim/service.go:463-489` | Claim увеличивает `Task.Revision` | Только lifecycle; Run получает `TaskRevision = task.ContentRevision`, snapshot получает оба числа |
| `internal/service/claim/service.go:700-720` | attempts exhausted увеличивает общий revision | Только lifecycle |
| `internal/service/claim/service.go:804-808` | `Run.TaskRevision = task.Revision` | `Run.TaskRevision = task.ContentRevision`; `TaskLifecycleRevision = task.Revision` |
| `internal/service/claim/service.go:925-935` | Snapshot `Revision = task.Revision` | Заполнять оба номера; content fields копируются как прежде |
| `internal/service/claim/service.go:888-916` | continuation block берёт `Review.TaskRevision` | Это content revision; при claim проверять равенство с `Task.ContentRevision`, либо атомарно возвращать `stale_review` при исторической ambiguity |
| `internal/service/commands/service.go:277-308` | Review request сравнивается с текущей lifecycle revision; Review сохраняет её | Сравнивать `task_revision` с `run.TaskRevision` и `task.ContentRevision`; сохранять content revision; lifecycle token проверять через locked current Task/run ownership |
| `internal/service/commands/service.go:314-350` | approve/changes requested инкрементируют revision | Только lifecycle; `ContentRevision` не меняется |
| `internal/service/commands/service.go:482-605` | admin requeue через общий Update | Только lifecycle, кроме явно отсутствующего content PATCH; `additional_attempts` — content/execution policy по принятой классификации, поэтому при его изменении инкрементировать content revision |
| `internal/service/runs/terminal.go:149-175` | complete/review submission инкрементирует revision | Только lifecycle; event `revision` остаётся lifecycle, добавить `content_revision` |
| `internal/service/runs/terminal.go:338-365` | fail инкрементирует revision | Только lifecycle |
| `internal/service/runs/terminal.go:514-534` | block инкрементирует revision | Только lifecycle |
| `internal/service/runs/terminal.go:630-650` | release инкрементирует revision | Только lifecycle |
| `internal/httpapi/handlers.go:431-480` | PATCH принимает `expected_revision`; review принимает `task_revision` | Сохранить оба request fields; в responses Task добавить `content_revision`, Review `task_revision` остаётся content alias |
| `internal/mcpserver/server.go:245-315` | `task_update` описан как создание новой revision | Описать lifecycle/content semantics; `expected_revision` не переименовывать |
| `internal/mcpserver/server.go:523-565` | `task_review.task_revision` подаётся в Review | Сохранить имя; явно документировать content revision и выдавать additive `content_revision` |
| `internal/store/postgres/runstore/runstore.go:52-58,289-340` | Run хранит один `task_revision` и snapshot | Сохранить колонку как content-compatible alias, добавить `task_lifecycle_revision` при необходимости и сериализовать оба snapshot numbers |
| `internal/store/postgres/reviewstore/reviewstore.go:37-44,84-122` | Review хранит `task_revision` | Сохранять content revision; не менять immutable historical rows |
| `internal/service/githandoff/continuation.go:34-115` | handoff отдаёт `TaskRevision` Review | Значение = content revision; добавить `content_revision` additive |
| `internal/runner/agent.go:423-425` | runner получает `claim.Task.Revision` | Передавать оба: `revision` lifecycle для диагностики и `content_revision` как task brief identity; run `task_revision` = content |
| `internal/observer/source/source.go:133-176,274-305` | observer читает `tasks.revision` и run task revision | Сохранить `revision` как current lifecycle; добавить `content_revision` в read-only view, не сравнивать run content token с lifecycle |
| `internal/observer/store/postgres/dispatch.go:239-252,695-733` | current task revision используется отдельно от run revision | Переименовать внутренние переменные; expected result продолжает использовать run content token, current lifecycle только advisory |
| `internal/observer/snapshots/snapshots.go:442` | snapshot наружу содержит `revision` | Добавить `content_revision`; существующий `revision` остаётся lifecycle |
| `migrations/00001_mvp_schema.sql:56-96,135,224` | tasks/runs/reviews не имеют content column | Добавить `00005_content_revision.sql`; новые snapshot JSON содержат оба номера |

Таблица не означает, что observer становится частью core mutation protocol. Он остаётся read-only consumer и должен получать те же два разных значения из view.

## Совместимость REST/MCP/OpenAPI

1. `expected_revision` во `PATCH /v1/tasks/{id}` и `task_update` MCP не переименовывается и продолжает означать lifecycle version. Старый клиент, передавший текущий `revision`, продолжает работать.
2. В `Task` responses REST и MCP добавляется `content_revision`. Поле additive; старые клиенты его игнорируют.
3. `Run.task_revision` и `Review.task_revision` не переименовываются в v1 из-за существующих клиентов, событий и idempotency fingerprints, но в документации получают точное значение: content revision. Добавляется additive `content_revision` в read responses, чтобы устранить неоднозначность для новых клиентов.
4. `task_review.task_revision` в REST/MCP остаётся обязательным checked content token. На переходный период сервер может принимать старый токен только если он равен `run.task_revision`; принимать текущий lifecycle `Task.revision` как замену нельзя после включения нового контракта, иначе вновь смешиваются семантики.
5. Существующие event payload с `revision` читаются как lifecycle revision. Новые события содержат оба поля: `revision` и `content_revision`. Исторические события не переписываются.
6. OpenAPI должен описать оба поля и комментарии к каждому. Generated bindings регенерируются одной согласованной задачей; ручное изменение generated files запрещено.
7. MCP tool schemas должны сохранить имена и обязательность существующих аргументов. Description для `task_update` меняется с «new revision» на «new lifecycle version and, when content changes, new content revision».
8. Idempotency fingerprint включает request payload как сейчас и не включает автоматически вычисленный `content_revision`. Replay возвращает сохранённый полный response с теми же обоими номерами. Повтор после state transitions не пересчитывает номер.
9. Observer/OpenCode additive contract получает `content_revision`, а существующий `run_task_revision` означает content revision Run. Сравнение `run_task_revision` с `current_task_revision` остаётся запрещённым.

## Влияние на существующие данные и replay идемпотентности

- Новые Task создаются с `revision = 1`, `content_revision = 1`.
- Существующие Task получают `content_revision = revision` в backfill. Это единственный детерминированный mapping без истории field-level diff; он не изменяет ни Task revision, ни Run, Review, events или idempotency response.
- Существующие idempotency responses replay-ятся байт-в-байт в смысле прежнего JSON. Они могут не содержать `content_revision`; это допустимый исторический response. Новые операции содержат поле.
- Существующие `task_runs.task_snapshot` получают additive `content_revision`, равный прежнему snapshot `revision`; старый snapshot `revision` не переписывается.
- Существующие Review immutable. Их `task_revision` не корректируется. Для новых записей это content revision. Если исторический continuation не согласуется с backfill, его нельзя «починить» редактированием Review; нужен одноразовый операторский reconciliation или запрет continuation с явной ошибкой до ручного решения.
- Request key replay должен выполняться до новых revision/content checks, как требует `IDEM-002`: retry старого успешного PATCH/claim/complete/review возвращает сохранённый response даже если текущие два номера уже изменились.
- Потеря ответа нового PATCH: повтор с тем же key возвращает тот же lifecycle/content pair и не инкрементирует ни один номер второй раз.
- Потеря ответа state-only transition: replay возвращает сохранённый lifecycle increment и прежний content revision.
- Потеря ответа content PATCH: replay возвращает оба инкрементированных номера; повтор не создаёт вторую content identity.

## Готовый к реализации план по файлам (вариант A)

1. **`migrations/00005_content_revision.sql`** — добавить колонку, backfill, defaults/checks, нормализацию snapshot JSON и upgrade diagnostics; down только для development.
2. **`internal/domain/model.go`** — добавить `Task.ContentRevision`, `TaskSnapshot.ContentRevision`, внутренний/аддитивный `Run.TaskLifecycleRevision`; документировать legacy `TaskRevision` как content token.
3. **`internal/store/postgres/taskstore/taskstore.go`** — добавить column в `Columns`/scan/create; изменить `Update` на typed update intent с conditional content increment; расширить conflict details обоими номерами.
4. **`internal/service/tasks/service.go`** — вычислять content diff для PATCH и dependency changes; передавать intent; сохранять additive event fields.
5. **`internal/service/tasks/propagation.go`** — явно передавать state-only intent.
6. **`internal/service/claim/service.go`** — заполнить Run content token и snapshot обоими номерами; добавить continuation consistency check.
7. **`internal/service/commands/service.go`** — Review валидирует `task_revision` против Run/ContentRevision; approve/changes-requested/requeue/resolve делают lifecycle-only update, кроме явно content-changing admin fields.
8. **`internal/service/runs/terminal.go`** — все terminal transitions передают lifecycle-only intent и добавляют оба номера в events.
9. **`internal/store/postgres/runstore/runstore.go`** — при необходимости добавить DB column для lifecycle claim token, сохранить compatibility с существующим `task_revision`, сериализовать snapshot оба номера.
10. **`internal/store/postgres/reviewstore/reviewstore.go`** — читать/писать content token и additive view field без изменения immutable review semantics.
11. **`internal/service/githandoff/continuation.go`** — expose content revision явно, сохранив `task_revision` alias.
12. **`internal/httpapi/handlers.go` и `internal/mcpserver/server.go`** — additive response fields, неизменные request names, новые descriptions и validation semantics.
13. **`api/openapi.yaml`** — описать `content_revision`, `TaskSnapshot.content_revision`, значения legacy `task_revision`; затем регенерировать bindings, если они есть.
14. **`internal/runner/agent.go`** — передавать worker оба номера и явно использовать content token для brief identity.
15. **`internal/observer/source/source.go`, `internal/observer/store/postgres/dispatch.go`, `internal/observer/snapshots/snapshots.go`, observer SQL views** — добавить content revision и сохранить запрет сравнения двух разных шкал.
16. **Тесты**: обновить соответствующие `*_test.go` в domain/service/store/transport и добавить реальный PostgreSQL integration suite; mocks не являются достаточной проверкой.

Порядок интеграции: migration/domain/store → service mutation paths → claim/review/run → transports/OpenAPI → runner/observer → integration tests. До изменения SPEC/DECISIONS реализацию начинать нельзя.

## Тестовый план на реальном PostgreSQL

1. **Migration/backfill:** создать baseline database с задачами на revision 1, 2 и 5, runs/reviews/snapshots; применить migration; проверить оба номера, отсутствие изменения immutable JSON кроме additive snapshot field и сохранность старых event/idempotency payloads.
2. **PATCH classification:** concurrent PATCH с одним `expected_revision` — ровно один успех; content PATCH увеличивает оба номера, state-only command увеличивает только lifecycle; stale lifecycle token даёт `revision_conflict`.
3. **State transition matrix:** claim, heartbeat, complete, fail (retryable/permanent), block, release, resolve, review approve/changes-requested, admin requeue и dependency propagation. После каждого transition проверить `Revision` и `ContentRevision` отдельно.
4. **Review binding:** reviewer с правильным `Run.TaskRevision`/content token проходит; текущий lifecycle token, отличающийся от content token, отклоняется; чужой Run, старый Run и mismatch content token отклоняются; `Review.task_revision` immutable.
5. **Rework invariant:** complete → review → `changes_requested` → claim continuation. Проверить равенство `Review.task_revision`, `Run.TaskRevision`, `TaskSnapshot.ContentRevision`, а также побайтовое равенство содержательных полей snapshots. Проверить, что lifecycle numbers различаются ожидаемо.
6. **Concurrent claims/takeover:** две claims одной Task и takeover истёкшей аренды. Убедиться, что lifecycle revisions сериализуются, content revision не меняется, старый fencing token отклоняется.
7. **Concurrent PATCH vs state mutation:** на реальном PostgreSQL проверить row lock, stale `expected_revision`, отсутствие частичного increment одного из счётчиков и отсутствие content increment при state-only winner.
8. **Idempotency after lost response/restart:** для create, content PATCH, state transition, claim, complete, fail, review и requeue имитировать потерю ответа и рестарт API; replay должен вернуть тот же response и оба номера без второй мутации.
9. **REST/MCP parity:** одинаковые requests дают одинаковые `revision`, `content_revision`, `task_revision`, continuation и error details; старый клиент без чтения additive полей продолжает работать.
10. **Observer parity:** views/export содержат current lifecycle и content revision; `run_task_revision` никогда не сравнивается с `current_task_revision`; result deduplication использует run content token там, где он является частью identity.
11. **Recovery:** backup/restore БД сохраняет оба номера, immutable snapshots, Reviews и idempotency records; после рестарта новые increments продолжаются без коллизий.
12. **Migration ambiguity:** на dataset с историческим changes-requested continuation миграция должна не менять audit records, а diagnostics должны перечислить несогласованные legacy chains и выбранную operator policy.

## Риски и цена

- **Историческая неоднозначность.** До миграции не записывались field-level content boundaries. Backfill `content_revision = revision` детерминирован, но не восстанавливает истинную историю. Цена: diagnostics и возможная ручная reconciliation для старых continuation chains.
- **Неполная классификация полей.** Если новый PATCH field забудут пометить content-changing, инвариант будет нарушен. Нужен единый typed update intent и тест на каждый UpdateRequest field.
- **Два числа в API.** Клиентам придётся различать lifecycle `revision` и content `content_revision`; additive поля и точные OpenAPI descriptions снижают риск.
- **Legacy имя `task_revision`.** Переименование в v1 сломает клиентов и fingerprints. Сохранение alias требует дисциплины: внутри кода нельзя использовать `TaskRevision` для lifecycle.
- **Больше миграционной поверхности.** Меняются schema, JSON snapshot, store scan, service transitions, transports, OpenAPI, runner и observer. Оценка — несколько связанных implementation tasks и полноценный PostgreSQL integration gate.
- **Нет exactly-once внешних side effects.** Разделение версий не меняет at-least-once guarantee и не защищает внешние Git/CI операции.

## Открытые вопросы координатору

1. Подтверждается ли классификация `max_attempts`, `available_at`, assignment policy и integration manifest как content fields? Рекомендуемая позиция — да, потому что они влияют на execution contract; `failed_attempts`, status, fencing и current run — lifecycle-only.
2. Разрешить ли после migration continuation для legacy Task, если backfill token не совпал с последним Review/Run, или ввести явную `legacy_content_ambiguous` ошибку до ручного requeue/PATCH?
3. Нужно ли добавлять отдельную DB колонку `task_lifecycle_revision` в `task_runs`, или достаточно хранить lifecycle number только в `task_snapshot.revision`? Рекомендуется добавить колонку для SQL/query diagnostics, не меняя legacy `task_revision` wire column.
4. Считать ли `content_revision` обязательным additive полем во всех REST/MCP responses сразу или сначала сделать его обязательным только для Task/Run/Review detail, сохранив list/event responses минимальными?
5. Утвердить ли backfill `content_revision = revision` как единственную baseline policy для уже существующих данных, с diagnostics вместо попытки переписать immutable Reviews?
6. После одобрения нужно ли синхронно обновить `docs/SPEC.md` §9/§10/§13/FIND-002 и `docs/DECISIONS.md` отдельным change-set до начала реализации? Рекомендуемый ответ — да; реализация без этого будет временно расходиться с источником истины.
