# Observer — implementation notes: canonical forms

- **Относится к:** [OBS-SPEC-001](OPENCODE_OBSERVER.md) v0.5, решения R1, R3, R4, R5.
- **Статус:** нормативные implementation notes; уточняют формат, не меняют
  требования спецификации.
- **Дата:** 2026-12-08.

Этот документ фиксирует точные canonical-формы `event_key`, `result_key`,
`event_id` и cursor'ов. Он не добавляет новых MUST к поведению observer'а и не
заменяет OBS-SPEC-001. Если формат в этом документе расходится со
спецификацией, действует спецификация, а документ исправляется.

## 1. Общие правила кодирования

- Кодировка — UTF-8 без BOM, без пробелов и переводов строк внутри значения.
- Разделитель компонентов — `|` (U+007C). Компонент **MUST NOT** содержать `|`.
- Canonical empty — пустой компонент между разделителями. Значение, которое
  отсутствует, и значение, равное пустой строке, кодируются одинаково.
- Регистр не нормализуется observer'ом: компоненты берутся в том виде, в каком
  их отдаёт TaskMesh view.
- `event_key`, `result_key` и `event_id` **MUST** вычисляться в коде observer'а
  (Go), а не через PostgreSQL `DEFAULT`, `gen_random_uuid()` или другой DB-side
  генератор. Cursor-последовательности MAY использовать PostgreSQL
  `BIGSERIAL`/`nextval`.
- Точный формат не меняет свойства уникальности SPEC: один state fingerprint
  даёт один `event_key`, разные fingerprint'ы — разные ключи.

## 2. `event_key` v1

Порядок компонентов фиксирован:

```text
<task_id>|<run_id>|<status>|<head_commit>|<run_task_revision>
```

| Компонент | Источник | Canonical-форма |
|---|---|---|
| `task_id` | событие | полный UUID в lowercase с дефисами |
| `run_id` | EVT-001b | полный UUID в lowercase с дефисами; canonical empty, если Run нет |
| `status` | `task.status` TaskMesh | enum в lowercase: `review`, `failed`, `blocked`, `cancelled`, `done` |
| `head_commit` | связанный Run | полный 40-hex SHA в lowercase без сокращений; canonical empty, если неизвестен |
| `run_task_revision` | `task_runs.task_revision` | десятичное целое без знака и ведущих нулей; canonical empty, если Run нет |

Правила:

- `status` — фактический TaskMesh status, а не `event_type`. Для `review_ready`
  они совпадают (`review`), для остальных типов тоже совпадают по EVT-002.
- `run_task_revision` равен null только когда `run_id` null. Если Run есть,
  revision обязана быть целым.
- `head_commit` не сокращается: `abc1234` запрещён, нужен полный SHA.
- `tasks.updated_at`, `task_updated_at`, `source_cursor`, `attempt`,
  `created_at` и observer-`updated_at` в ключ не входят.
- Ключ не содержит версии в строке. Метка «v1» — версия этого документа.
  Формат v1 заморожен после первого deploy: изменение — breaking migration с
  пересчётом и дедупликацией существующих ключей; в v1 оно не допускается.

## 3. `result_key` v1

Порядок компонентов отличается от `event_key`:

```text
<task_id>|<run_id>|<run_task_revision>|<head_commit>
```

| Компонент | Canonical-форма |
|---|---|
| `task_id` | полный UUID lowercase с дефисами |
| `run_id` | полный UUID lowercase с дефисами |
| `run_task_revision` | десятичное целое без знака и ведущих нулей |
| `head_commit` | `coalesce(head_commit, '')`: полный 40-hex SHA или canonical empty |

`event_key` и `result_key` используют одну дисциплину canonical empty и один
разделитель. `result_key` — ключ результата, а не события: `event_id` и
`delivery_id` в него не входят.

## 4. `event_id`

```text
event_id = UUIDv5(namespace, event_key)
```

- Namespace зафиксирован: `0b6f6c0e-6f2a-5f63-9b0a-6d1f2c3e4a5b`.
- Вход — ровно canonical `event_key` из §2, без префиксов и нормализации.
- Один `event_key` даёт один `event_id` при повторном poll, рестарте observer'а
  и snapshot reconciliation.
- `event_id` не зависит от PostgreSQL; он не вычисляется в БД.

## 5. Cursor-форматы

Все cursor'ы — типизированные opaque-значения с версией. Клиент **MUST NOT**
разбирать их и **MUST NOT** подменять один тип другим.

| Cursor | Префикс | Payload (base64url от compact JSON) | Назначение |
|---|---|---|---|
| `event_cursor` | `evt1_` | `{"seq":<int64>}` | монотонная последовательность событий |
| `delivery_cursor` | `dlv1_` | `{"seq":<int64>}` | монотонная последовательность реальных мутаций delivery |
| `snapshot_cursor` | `snp1_` | `{"v":<snapshot_version>,"c":"<consumer_id>","u":"<RFC3339Nano UTC>","t":"<task_id>","f":"<filter_key>"}` | позиция внутри версии snapshot |
| `read_cursor` | `src1_` | `{"cursor":"<TaskMesh source cursor>"}` | durable позиция audit stream; не отдаётся consumer'у |

Правила:

- `base64url` — без padding (`-` и `_` вместо `+` и `/`).
- `snapshot_cursor` содержит `snapshot_version`, `consumer_id`, `updated_at`,
  `task_id` и filter binding. Cursor другого consumer'а, другой версии,
  истёкшей версии или другого `filter_key` — `invalid_request`.
- `delivery_cursor` отражает реальные мутации: создание, ack, supersede и
  `expired`. Read receipt `pending → delivered` новый cursor не назначает.
  `delivery_id` и `event_key` не меняются.
- `delivery_cursor` — нижняя граница `mutation_seq`: валиден любой
  неотрицательный `seq`, даже если строк с ним уже нет; malformed cursor,
  чужой тип или отрицательный `seq` — `invalid_request`.
- `next_delivery_cursor = null` означает конец выборки (элементов больше нет), а
  не сброс durable cursor клиента.
- `event_cursor`, `delivery_cursor`, `snapshot_cursor` и `read_cursor`
  невзаимозаменяемы. Cursor с чужим префиксом — `invalid_request`.
- `read_cursor` хранится в БД как `bigint` (схема 00001); формат `src1_` из
  таблицы выше применяется только если курсор когда-либо будет отдан наружу —
  сейчас он внутренний и не кодируется.
- `source_cursor` события не является observer-cursor'ом: это provenance из
  TaskMesh audit либо детерминированный snapshot-ключ. Для snapshot-варианта
  используется `srcsnap1_` + base64url(`{"t":"<task_id>","u":"<RFC3339Nano UTC>"}`);
  `source_cursor` в `event_key` не входит.

Пример `snapshot_cursor` (payload до base64url):

```json
{"v":42,"c":"cns_7f1e","u":"2026-12-08T10:15:28.123456789Z","t":"11111111-1111-4111-8111-111111111111","f":"0f1c9e8b7a6d5c4b3a291807f6e5d4c3b2a1908f7e6d5c4b3a291807f6e5d4c3"}
```

### 5.1. `filter_key` для snapshot

Canonical-строка фильтра строится из фактических параметров запроса:

```text
project=<uuid|*>;status=<sorted csv|*>;limit=<int>
```

- `status` сортируется по алфавиту; дубликаты удаляются.
- `*` означает отсутствие фильтра.
- `limit` входит в binding: смена `limit` при переданном `snapshot_cursor`
  возвращает `invalid_request`, а не новую страницу.
- `consumer_id` в `filter_key` не входит: consumer — отдельная колонка
  `observer_snapshots.consumer_id` и отдельный компонент `"c"` в cursor'е.
- `filter_key` — SHA-256 hash canonical-строки выше в lowercase hex (64
  символа). В `observer_snapshots.filter_key` и в cursor-компоненте `"f"`
  хранится только hash, не исходная строка.
- `status=*` остаётся форматом внутреннего вызова `snapshots.Filter`; HTTP-слой
  `GET /tasks` всегда связывает явный набор статусов, поэтому через API `*` не
  достигается. Формат ключа от этого не меняется.

## 6. Test vectors

Идентификаторы ниже — полные UUID; SHA — полный lowercase 40-hex.

### 6.1. Положительные

Состояние A (audit и snapshot одного fingerprint'а):

```text
task_id           = 11111111-1111-4111-8111-111111111111
run_id            = 22222222-2222-4222-8222-222222222222
status            = review
head_commit       = abcdef0123456789abcdef0123456789abcdef01
run_task_revision = 7
```

```text
event_key  = 11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|review|abcdef0123456789abcdef0123456789abcdef01|7
event_id   = 560cfa76-7da4-58ce-8069-e88213c6978b
result_key = 11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|7|abcdef0123456789abcdef0123456789abcdef01
```

Audit event и snapshot, найденные по отдельности, обязаны дать этот же `run_id`,
`event_key` и `event_id`.

Изменение `tasks.updated_at`, `source_cursor`, `attempt` или
`task_updated_at` при том же состоянии **MUST NOT** менять `event_key`.

Состояние B (событие без Run):

```text
task_id           = 33333333-3333-4333-8333-333333333333
run_id            = null
status            = cancelled
head_commit       = null
run_task_revision = null
```

```text
event_key = 33333333-3333-4333-8333-333333333333||cancelled||
event_id  = 94af2792-e433-51af-9256-b99f4972d63f
```

Двойной разделитель и пустой хвост — canonical empty, а не ошибка. Если
`task.cancelled` audit record существует, но `run_id` в нём null, результат
тот же: `run_id`, revision и Git metadata равны null. `cancelled` без Run не
подставляет `run_id`/`head_commit` прежнего `succeeded` Run.

### 6.2. Отрицательные

Разные значения компонентов дают разные ключи:

```text
task_id           = 11111111-1111-4111-8111-111111111111
run_id            = 44444444-4444-4444-8444-444444444444
status            = failed
head_commit       = null
run_task_revision = 8
```

```text
event_key = 11111111-1111-4111-8111-111111111111|44444444-4444-4444-8444-444444444444|failed||8
event_id  = 1c83dc12-5bea-5361-bbc8-ff7b60d9ffa0
```

Проверки, которые обязаны падать:

- тот же `task_id`/`run_id`/`status`, но другой `head_commit` — другой
  `event_key`;
- тот же `task_id`/`run_id`/`status`, но другой `run_task_revision` — другой
  `event_key`;
- сокращённый `head_commit` (`abc1234`) — невалидный вход, а не ключ;
- `run_task_revision` с ведущими нулями (`07`) — не canonical;
- `status`, взятый из `event_type` вместо TaskMesh status, при расхождении —
  невалидный ключ;
- `delivery_cursor` передан в `GET /tasks?snapshot_cursor=...` — `invalid_request`;
- `event_cursor` передан как `delivery_cursor` — `invalid_request`;
- `snapshot_cursor` другой версии, другого `filter_key` или чужого
  `consumer_id` — `invalid_request`;
- `snapshot_cursor` после `expires_at` версии — `invalid_request`;
- `delivery_cursor` с несуществующим, но неотрицательным `seq` — валидная
  нижняя граница и пустой результат, а не ошибка;
- `delivery_cursor` с отрицательным `seq` или malformed payload —
  `invalid_request`.

## 7. Ограничения

Эти notes фиксируют выбранный формат. Они не расширяют non-goals, не добавляют
новых полей события и не меняют требования EVT-001…EVT-013, STORE-001…STORE-023
и API-001…API-029. Имена и сигнатуры OpenCode V2 plugin SDK сюда не входят и
проверяются при реализации plugin'а.

## 8. Имена колонок observer views

- `observer_event_metadata` отдаёт `type` (`event_type` события TaskMesh) и
  `created_at` (время события) без переименования; эти имена — часть контракта.
- `source_cursor` в view имеет тип `bigint`. Преобразование в opaque string
  (`source_cursor` события EVT-001) выполняет observer; view его не кодирует.
- `resulting_status` для `task.failed`: JSON-`null` в ключе `status` и
  отсутствие ключа одинаково дают fallback `failed`.

## 9. Инвариант `delivery_cursor = mutation_seq`

`observer_deliveries.delivery_cursor` — `bigint NOT NULL UNIQUE` без `DEFAULT` и
без собственной sequence. Отдельного счётчика у delivery нет: значение
назначает writer.

Инвариант: `delivery_cursor` строки delivery равен `mutation_seq` последней
реальной мутации этой delivery. Writer в одной транзакции берёт `nextval`
последовательности колонки `observer_delivery_mutations.mutation_seq`
(`observer.observer_delivery_mutations_mutation_seq_seq`), пишет строку журнала
`observer_delivery_mutations` с этим `mutation_seq` и обновляет
`observer_deliveries.delivery_cursor` тем же значением. Read receipt
`pending → delivered` в журнал не пишется и cursor не двигает.

Инвариант проверяется тестами OBS-IMP-005. DB-trigger для него сознательно не
вводится: источник истины журнала — writer, а не триггер.

## 10. Канонические метаданные snapshot-строки

`GET /tasks` обязан отдавать `event_id`, `event_key`, `event_type`,
`project_name` и `reviewed_run_id` для каждой строки: схема
`TaskSnapshotItem` не допускает `null` в этих полях. Метаданные
материализуются **один раз при создании версии** в той же транзакции, что и
`observer_snapshot_items.payload`. Страница читает только payload версии и не
обращается к живым источникам, поэтому `event_id`, `event_key`, `run_id`,
Git-поля и `created_at` не меняются между страницами и повторами одной версии
(API-013, STORE-022).

Порядок разрешения при создании версии:

1. `project_name` всегда берётся из `observer_project_metadata`. Если проекта
   там нет, строка пропускается: это аномалия, а не норма. Событие не является
   источником имени проекта.
2. `status` без канонического типа события (`events.TypeForStatus`) — строка
   пропускается.
3. `review`: canonical reviewed run по OBS-012c
   (`SucceededRuns` + `CanonicalReviewedRun`) и его `GitResult`. Нет run —
   строка пропускается (EVT-006).
4. `failed`/`blocked`/`cancelled`/`done`: provenance по EVT-001b
   (`Provenance` по `resulting_status`), затем `Run`/`GitResult` по `run_id`.
   Нет записи или `run_id = null` — run и Git остаются nil.
5. Собирается `events.Input` и вызывается `events.Normalize`. `false` или
   `events.ErrInvalidState` (например, `head_commit` не 40-hex) — строка
   пропускается без ошибки версии, как это делает reconcile.
6. `event_id`, `event_key`, `event_type`, `run_id`, `run_task_revision`,
   `attempt`, `base_commit`, `head_commit`, `result_ref`, `source_cursor`,
   `task_updated_at` берутся из результата `Normalize`. `reviewed_run_id`
   заполняется только для canonical reviewed run, иначе `null`.
7. Если в `observer_events` есть **не superseded** строка с точным
   `event_key`, используются её `event_id`, `created_at`, `event_cursor` и
   `source_cursor`: событие иммутабельно, версия от этого не «плывёт».
   Superseded-события не используются.
8. Если строки нет, событие синтезируется: `created_at` равен `created_at`
   версии, `source_cursor` — `events.SnapshotSourceCursor`.
9. `done` без реального события (нет строки с этим `event_key`) пропускается:
   `done`-события создаются только при включённой подписке (EVT-002/EVT-008),
   иначе клиент получил бы actionable-идентичность события, которое никогда не
   придёт. Для остальных статусов синтез допустим.

Так как пропущенные строки не попадают в версию, `limit` и
`next_snapshot_cursor` считаются по materialized-строкам напрямую.

`event_cursor` присутствует только у строк с материализованным событием; у
синтезированных строк его нет (поле необязательное по OpenAPI).
