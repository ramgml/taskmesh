# Доставка findings ревью исполнителю: проект спецификации

Статус: проектное предложение. Реализация не выполнена, код не изменён.
После одобрения владельцем требования вносятся синхронно в `docs/SPEC.md`,
`docs/DECISIONS.md`, `docs/AGENT_PROTOCOL.md` и `api/openapi.yaml` (§9),
и только затем реализуются. До этого момента нормативным источником
остаётся `docs/SPEC.md`.

Редакция координатора по трём черновикам команды:
`docs/review-findings-drafts/01-architecture.md` (architect,
`anymodel/cx/gpt-6.3-astra`, effort `max`),
`docs/review-findings-drafts/02-spec-text.md` (technical-writer,
`anymodel/cx/gpt-6.3-astra`, effort `high`),
`docs/review-findings-drafts/03-tests.md` (tester,
`llmgate/go/deepseek-v4.1-flash`, effort `high`).

## 1. Проблема

После `changes_requested` исполнитель не мог прочитать `summary` и
`findings` ревью. Наблюдаемый случай: задача без Git-профиля, прогон
`self_reported`. Проверенные по коду дыры:

1. `task_get` (REST и MCP) не возвращает reviews/findings
   (`internal/mcpserver/server.go`, `internal/httpapi/handlers.go`).
2. Claim continuation возвращает только `continuation_of`/`review_id`:
   `continuation()` в `internal/service/claim/service.go` не подключает
   `BuildContinuation` из `internal/service/githandoff/continuation.go`,
   который уже умеет загружать findings.
3. Событие `task.reviewed` содержит только
   `decision`/`review_id`/`head`/`revision`/`status`
   (`internal/service/commands/service.go`). Дополнительно тот же тип
   события публикуется при `complete` до review — consumer не отличает
   передачу на review от фактического решения.
4. `run_git_handoff_get` для прогона без Git handoff возвращает
   `git_result_required` до чтения Review
   (`internal/service/githandoff/continuation.go`, `HandoffForRun`).
5. Для Git-прогонов top-level `Findings` в `ReviewerHandoff` не имеет
   JSON-тега `json:"findings"` и сериализуется как `Findings`, тогда как
   вложенный `Review.findings` — в нижнем регистре.

Хранение при этом исправно: `Review` и findings атомарно пишутся в
`task_reviews`/`review_findings`, сервис чтения их уже умеет
(`internal/store/postgres/reviewstore`). Проблема — только в read path.

Временным workaround координатор дописал findings в `instructions`
(ревизия 5 → 6). Это нарушает REWORK-002 и после реализации настоящей
спецификации должно быть убрано отдельной ревизией.

## 2. Решения координатора по открытым вопросам черновиков

| Вопрос | Решение | Обоснование |
|---|---|---|
| Семантика `last_review` | Последний Review любого `decision`; после `approved` его `findings` — пустой массив | agreements architect+writer+tester AC-FND-07; воркер различает rework по `decision` и статусу задачи |
| Поля continuation | `review_id`, `continuation_of`, `task_revision`, `head_commit`, `summary`, `findings` | имя `head_commit` как в `Review`; вариант writer `reviewed_head_commit` отклонён |
| Handoff без Git | 200 OK, `git_available: false`, Git-поля `null`, findings сохранены | MCP-008 требует findings в handoff read model; ошибка теряет их. Ожидание tester N-FND-10/S-FND-01 пересмотрено |
| История reviews | `reviews[]` newest-first (`created_at DESC, id DESC`), без пагинации в первой версии | число review на задачу мало; аддитивная пагинация возможна позже |
| Ревизия при rework | Числовая `Task.revision` — версия конкурентности жизненного цикла, растёт на state-переходах (текущее поведение). Инвариант REWORK-002 — неизменность *содержания*: `instructions`, `acceptance_criteria`, `context` и содержательный `task_snapshot`. `Review.task_revision` неизменяема | Разводит позицию writer FIND-002 и фактическое поведение `taskstore.Update` (замечание architect п.8). Разделение content/lifecycle revision реализовано (CR-1/CR-2, вариант A): `Task.content_revision` — content identity, `Task.revision` — lifecycle/`expected_revision`; `Review.task_revision` — content token с аддитивным алиасом `content_revision` |
| Discriminator событий | `task.reviewed` получает `phase`: `submitted` (complete до review, `review_id: null`) и `decision` (фактический review) | architect п.4; новый тип события не требуется |
| Авторизация чтения findings | Требуется scope `tasks:read` и членство в проекте задачи на всех четырёх точках чтения, включая continuation в claim | writer FIND-009; scope `review` сам по себе права чтения не даёт |
| `finding.id` в MCP | MCP принимает клиентский `id` так же, как REST; отсутствующий генерируется сервером | Паритет FIND-008; закрывает риск replay-конфликта из tester Q5/N-FND-13 |
| PATCH между review и claim | Разрешён обычным порядком; continuation в claim ссылается на review с его `task_revision`, воркер сверяется с актуальным snapshot | writer Q5; явная привязка ревизий делает расхождение обнаружимом |
| Лимиты | Размер findings при записи уже ограничен существующими лимитами тел запросов; отдельной пагинации в этой версии нет | Открытый вопрос writer/architect отложен осознанно |

## 3. Нормативные требования

### FIND-001. Канонический источник

`Review` — единственный канонический источник findings. Finding хранится
внутри immutable Review со стабильными `id`, `severity`, optional
`path`/`line`, `body`, `required` (§26.2). Сервер MUST NOT изменять или
удалять findings созданного Review; закрытие finding фиксируется новым
Review, а не правкой старого.

### FIND-002. Ревизия требований при rework

`Review.task_revision` — ревизия требований, проверенная reviewer.
`changes_requested` и доставка findings MUST NOT изменять содержание
требований (`instructions`, `acceptance_criteria`, `context`). Новый Run
получает тот же содержательный `task_snapshot`, что и проверенный Run;
run-specific поля (`run_id`, lease, fencing, `continuation_of`,
`review_id`, новый `result_ref`) исключением не являются. Числовая
`Task.revision` растёт на state-переходах по существующим правилам и не
является частью содержательного инварианта. Изменение требований —
отдельный revisioned PATCH до claim, не способ передать findings.

### FIND-003. Findings в `task_get`

REST `GET /v1/tasks/{id}` и MCP `task_get` MUST возвращать `reviews`
(все Review задачи, newest-first) и `last_review` (последний Review или
`null`). `last_review` — тот же объект, что элемент `reviews`, а не копия.
Каждая запись сохраняет `id`, `task_id`, `run_id`, `task_revision`,
`head_commit`, `reviewer_id`, `decision`, `summary`, `findings`,
`created_at`. Для `approved` поле `findings` присутствует как массив
(обычно пустой).

### FIND-004. Findings в continuation claim

Если claim создаёт Run как continuation после `changes_requested`, ответ
MUST содержать блок `continuation` с `review_id`, `continuation_of`,
`task_revision`, `head_commit`, `summary` и полным `findings` исходного
Review. `continuation.task_revision` совпадает с `Review.task_revision`;
`head_commit` — с проверенным head или `null` для non-Git результата.
Для обычного claim блок отсутствует или `null`; replay с тем же
`request_key` возвращает идентичный сохранённый ответ.

### FIND-005. Findings в событиях

Фактический review публикует `task.reviewed` с `phase: "decision"`,
содержащий `review_id`, `task_id`, `run_id`, `task_revision`,
`decision`, `summary`, `head_commit` и полный `findings`.
Событие передачи результата на review имеет `phase: "submitted"`,
`review_id: null`, `decision: null`, `findings: []`. Consumer MUST
различать фазы. Исторические события без новых полей остаются читаемыми;
полный Review для них доступен через `task_get`.

### FIND-006. Findings в Git handoff при его наличии

`GET /v1/runs/{id}/git-handoff` и `run_git_handoff_get` возвращают один
read model: Git-поля по §26 без credentials, а также `review` (или
`null`), top-level `findings` в нижнем регистре, `review_id`, `summary`,
`continuation_of`.

### FIND-007. Отсутствие Git handoff не теряет findings

Если Run существует и у caller есть project-read доступ, handoff read
model возвращается с HTTP 200: `git_available: false`, Git-поля `null`,
но `review`/`findings` отдаются по связанному Review. Без Review:
`findings: []`, `review_id: null`, `summary: null`. Ошибка
`git_result_required` для этого read endpoint больше не применяется.

### FIND-008. REST/MCP паритет

`task_get`, `task_claim`, `event_list`/`GET /v1/events` и Git handoff
используют один domain service и одну проекцию на обоих транспортах.
Транспорт MUST NOT добавлять, скрывать или пересчитывать findings.

### FIND-009. Авторизация чтения findings

Каждое чтение findings требует scope `tasks:read` и членства в проекте
задачи — через `task_get`, continuation в claim, события и handoff.
Scope `review` разрешает только review action и сам по себе чтение не
даёт. Ошибки авторизации MUST NOT содержать `summary` или `body`
findings и не раскрывать их существование вне проекта.

### FIND-010. Запрет дублирования в требования

Review action и доставка findings MUST NOT копировать текст findings в
`Task.instructions`, `acceptance_criteria`, `context` или
`task_snapshot`. Проекции в read-моделях копированием не считаются:
источник один — immutable Review.

### FIND-011. Обратная совместимость

Новые поля (`reviews`, `last_review`, `continuation`, `phase`,
`git_available`, findings в событиях) — additive. Существующие request
fields, fingerprint идемпотентности, коды ошибок, cursor и переходы
состояний не меняются. Старый клиент без новых полей работает как прежде,
но findings не получает. Единственное поведенческое изменение —
FIND-007 (200 вместо `git_result_required` на handoff read endpoint),
оно фиксируется в release notes при реализации.

### FIND-012. Идемпотентность

Повтор `task_review` с тем же `request_key` и payload возвращает тот же
Review, те же finding ids и не создаёт второй Review/событие; другой
payload с тем же ключом — `idempotency_conflict`. Повтор claim с тем же
ключом возвращает сохранённый ответ, включая continuation с findings.

### FIND-013. Паритет `finding.id`

REST и MCP `task_review` одинаково обрабатывают `finding.id`: если
клиент передал id, он сохраняется; если нет — генерируется сервером.
Валидация уникальности id внутри одного Review одинакова на обоих
транспортах.

## 4. Read-модели

| Точка | Новые поля | Обязательность |
|---|---|---|
| `task_get` | `reviews[]`, `last_review` (Review или `null`) | всегда присутствуют |
| claim result | `continuation {review_id, continuation_of, task_revision, head_commit, summary, findings[]}` | только для rework-claim, иначе отсутствует/`null` |
| Событие `task.reviewed` | `phase`, `task_id`, `task_revision`, `summary`, `findings[]` (+ существующие `review_id`, `run_id`, `decision`, `head`, `revision`, `status`) | `phase=decision`: все поля; `phase=submitted`: review-поля пустые/`null` |
| Git handoff | `git_available`, nullable `profile`/`handoff`, top-level `findings[]`, `review_id`, `summary`, `review` | всегда; без Git — `git_available: false` |

Формат элемента Review и Finding — существующая сериализация
`domain.Review`/`domain.ReviewFinding` (`id`, не `review_id`, внутри
объекта Review; `review_id` — только в ссылках continuation/события).

## 5. Отклонённые альтернативы

- **Findings в `instructions`** — нарушает FIND-002/REWORK-002, теряет
  структуру и привязку к `run_id`/`head_commit`.
- **Findings в `task.context`** — нетипизированный JSONB, мутабельный
  PATCH-ем, входит в snapshot; не источник истины.
- **Отдельная сущность `task_comments`** — избыточна для reviewer →
  worker доставки; оправдана только для общих комментариев вне review
  (обсуждения, упоминания, operator notes) и тогда ссылается на
  `review_id`/`finding_id`, не заменяя Review.
- **Только `run_review_get` вместо FIND-007** — лишний endpoint, когда
  MCP-008 уже определяет handoff read model с findings.

## 6. Критерии приёмки

Полный набор — 15 критериев AC-FND-01…15 в
`docs/review-findings-drafts/03-tests.md` с двумя поправками координатора:

- AC-FND-05/N-FND-10: `run_git_handoff_get` без Git возвращает успешный
  envelope FIND-007, а не `git_result_required`.
- AC-FND-09/S-FND-08: «revision не меняется» читается как неизменность
  содержания требований и ссылок `Review.task_revision` /
  `Run.task_snapshot` (FIND-002), а не числовой `Task.revision`.

Остальные критерии без изменений: доставка через `task_get` и claim,
другой агент после `prefer_original`, `original_only`, Git-путь не
сломан, `approved` без continuation, несколько циклов (latest wins,
история цела), точность структуры findings, REST/MCP паритет,
идемпотентность после рестарта, авторизация, конкурентный claim,
generic `claim_next`.

## 7. Тестовые сценарии

18 позитивных (S-FND-01…18) и 14 негативных (N-FND-01…14) сценариев на
реальном PostgreSQL — в `docs/review-findings-drafts/03-tests.md`
(предусловие, шаги API-вызовами, ожидаемое поле проверки). Поправки
координатора из §2 и §6 применяются к S-FND-01 (шаг 4), S-FND-08,
N-FND-10. Точки расширения существующих тестов перечислены в конце
черновика tester.

## 8. Контекст и ограничения реализации (после одобрения)

- Источник истины — PostgreSQL; findings не дублируются в Task.
- Один task — не более одного активного run (claim-транзакция как сейчас).
- Секреты не попадают в findings по существующим правилам; сервер их не
  валидирует семантически, но логировать тела findings нельзя.
- `BuildContinuation` подключается к claim либо заменяется эквивалентным
  общим builder; transport handlers SQL не пишут.

## 9. План внесения в нормативные документы

После одобрения §2–§4 координатор/исполнитель синхронно меняет:

1. `docs/SPEC.md`: FIND-001…013 в §18/§21/§23/§25/§26.2, правки
   REWORK-002/REWORK-003, MCP-008, ACC-030…034 (текст — черновик writer
   §4 с поправками §2).
2. `docs/DECISIONS.md`: запись о read-модели findings и отказе от
   записи в instructions.
3. `docs/AGENT_PROTOCOL.md`: `task_get`/`task_claim`/`event_list`
   получают findings; handoff без Git возвращает 200.
4. `api/openapi.yaml`: поля `reviews`, `last_review`, `continuation`,
   `phase`, `git_available`, nullable Git-поля handoff.
5. Отдельной ревизией задачи advance-base убрать workaround-append
   findings из `instructions`.
6. Только после пп. 1–4 — реализация и тесты по §6–§7.

## 10. Открытые вопросы вне этой спецификации

1. Разделение числовой `Task.revision` на content revision и lifecycle
   version (замечание architect п.8) — **реализовано** (CR-1/CR-2, вариант A,
   см. D21 в `DECISIONS.md` и FIND-002 в `SPEC.md`): `ContentRevision`
   растёт только на content PATCH, `Review.task_revision` — content token.
2. Лимиты и пагинация `reviews` при аномально длинной истории;
   `resolved_finding_ids` из REWORK-005 как отдельное поле ReviewView.
3. Общая сущность комментариев (`task_comments`), если появится
   conversation вне review.
