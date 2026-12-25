# Доставка review findings: критерии приёмки и тестовые сценарии

Документ фиксирует проверяемый контракт для доставки `summary` и `findings`
последнего `changes_requested` review исполнителю. Это только критерии
приёмки и сценарии: реализация, тесты и `docs/SPEC.md` этим документом не
меняются.

Исходные требования: `docs/SPEC.md` §9.1, RESULT-006, §21 MCP-006/MCP-008,
§26.2, REWORK-001..005, ACC-019, ACC-025; `docs/DECISIONS.md` D15.

## Область проверки и среда

- Все сценарии выполняются на реальном PostgreSQL через `testkit.New` с
  применёнными миграциями (`MIGRATIONS`), а не на mocks. Запуск:
  `TEST_DATABASE_URL=... make integration` или целевой `go test -tags=integration`.
- Шаги сценариев выполняются публичными REST/OpenAPI и MCP вызовами либо
  сервисным слоем того же процессора. Прямой SQL допустим только для
  наблюдения за состоянием PostgreSQL (счётчики строк, сохранённая история),
  для проверки неизменяемости и для симуляции истечения `preferred_until`
  (`UPDATE tasks SET preferred_until = now() - interval '1 second'` без
  изменения `revision`, `status` и других полей). Прямой SQL не используется
  для создания review, findings, runs и переходов состояний.
- Целевые публичные поля контракта, которые проверяют сценарии:
  - `GET /v1/tasks/{id}` и MCP `task_get`: объект `last_review` с полями
    review (`id`, `run_id`, `task_revision`, `head_commit`, `decision`,
    `summary`, `findings`, `reviewer_id`, `created_at`);
  - ответ `POST /v1/claims` и MCP `task_claim`: `task`, `run`, `handoff`
    (для Git-задачи) и `continuation` с `review_id`, `continuation_of`,
    `summary`, `findings`; у нового Run сохраняются `run.continuation_of`,
    `run.review_id` и `run.task_revision`. Точное имя и место обёртки
    `continuation` вынесены в Q1; до фиксации Q1 один и тот же путь
    обязателен для REST и MCP;
  - `GET /v1/runs/{id}/git-handoff` и MCP `run_git_handoff_get`: прежний
    read model с `review` и `findings`, без credentials.
- `summary` и `findings` последнего review должны быть доступны без вызова
  `run_git_handoff_get` и без наличия Git-профиля у задачи.
- Даты и порядок: «последний review» определяется порядком
  `task_reviews.created_at DESC, id DESC`; история review и findings не
  перезаписывается.
- Для проверки «история сохранена» у задачи без Git-профиля используется
  чтение через `reviewstore.ByTask`/`ByTaskTx` и SQL-счётчики
  `task_reviews`/`review_findings` на той же реальной базе; у Git-задачи
  дополнительно проверяется `run_git_handoff_get` старого Run. Вопрос о
  публичном списке review — Q3.

## Критерии приёмки

Каждый критерий должен давать однозначный ответ «да/нет» после прогона
сценариев.

1. **AC-FND-01. Доставка через `task_get`.** После `changes_requested` с
   `summary` и findings `GET /v1/tasks/{id}` и MCP `task_get` возвращают
   `last_review` с тем же `id`, `run_id`, `task_revision`, `decision`,
   `summary` и всеми findings; поля каждого finding (`id`, `severity`,
   `path`, `line`, `body`, `required`) совпадают с сохранёнными. Условие не
   зависит от наличия Git-профиля.
2. **AC-FND-02. Доставка через `claim`.** Claim того же агента после
   `changes_requested` успешен, создаёт новый Run с
   `run.continuation_of = reviewed_run_id`,
   `run.review_id = review_id` и отдаёт в ответе `summary` и `findings`
   последнего `changes_requested` review. Для получения findings не нужен
   `run_git_handoff_get`.
3. **AC-FND-03. Другой агент после окна `prefer_original`.** При
   `prefer_original` другой совместимый агент до `preferred_until` получает
   отказ `assignment_restricted`, а после `preferred_until` успешно
   захватывает задачу и получает те же `continuation_of`, `review_id`,
   `summary` и `findings`. `preferred_agent_id` обновляется на агента
   проверенного Run при каждом `changes_requested`.
4. **AC-FND-04. `original_only`.** Другой агент не может захватить задачу ни
   до, ни после `preferred_until` (отказ `assignment_restricted`); исходный
   агент получает продолжение с findings.
5. **AC-FND-05. Задача без Git-профиля.** Полный цикл
   `changes_requested → task_get/claim с findings` работает у задачи без
   `git_profile_id`; отсутствие Git-профиля не даёт `git_result_required`
   при чтении findings и claim. `run_git_handoff_get` для такого Run
   по-прежнему возвращает `git_result_required`, но не является условием
   доставки.
6. **AC-FND-06. Git-профиль не сломан.** У задачи с `git_profile_id` claim
   после `changes_requested` сохраняет прежний Git handoff: новый Run
   получает `handoff` с `base_commit = reviewed head`, новой уникальной
   `result_ref`, `run.continuation_of`, `run.review_id` и те же findings;
   старый `result_ref` не меняется; `run_git_handoff_get` старого Run
   возвращает его review и findings без credentials.
7. **AC-FND-07. `approved` не создаёт continuation.** Review с
   `approved` переводит Task в `done`, не создаёт continuation с findings и
   не открывает новый Run; повторный claim отклоняется (`task_not_claimable`
   или `invalid_state` по текущей семантике), число runs не растёт.
   `last_review` отражает `approved` с его `summary` и пустыми
   `findings`, а не findings прежнего `changes_requested` как активного
   rework.
8. **AC-FND-08. Несколько циклов.** После двух и более циклов
   `changes_requested` в `last_review` находятся `summary` и findings
   последнего review (latest wins); `continuation_of` и `review_id` нового
   Run ссылаются на последний проверенный Run и последний review; прежние
   review и findings остаются неизменными в истории; после цикла,
   выполненного другим агентом, `preferred_agent_id` указывает на него.
9. **AC-FND-09. Revision требований не меняется.** `changes_requested`,
   доставка findings через `task_get` и `claim` не увеличивают
   `task.revision` и не меняют `instructions`/`acceptance_criteria`;
   `review.task_revision`, `reviewed_run.task_revision`,
   `new_run.task_revision` и `new_run.task_snapshot.revision` равны
   `task.revision` до и после доставки. Отдельный разрешённый PATCH после
   review по-прежнему создаёт новую revision со своим `expected_revision`.
10. **AC-FND-10. Точность структуры findings.** `findings` возвращаются
    массивом (пустой список — `[]`), каждый элемент сохраняет `id`,
    `severity`, `path`, `line`, `body`, `required`; `summary` возвращается
    без изменений; повторное чтение даёт тот же набор и те же значения
    (порядок стабилен/сопоставим по `id`). Findings и summary не содержат
    секретов и не подменяются данными другого review.
11. **AC-FND-11. Паритет REST и MCP.** Для одного и того же состояния
    задачи `task_review`, `task_get`, `task_claim` и
    `run_git_handoff_get` через REST и MCP возвращают эквивалентные
    `last_review`, `summary`, `findings`, `continuation_of`, `review_id` и
    одинаковые стабильные коды ошибок. MCP `task_review` принимает
    клиентские `finding.id` так же, как REST, либо иначе обеспечивает
    одинаковый fingerprint при повторе (Q5).
12. **AC-FND-12. Идемпотентность.** Повтор `review` с тем же `request_key`
    и тем же payload возвращает сохранённый ответ с тем же review и теми же
    findings и не создаёт новые строки `task_reviews`/`review_findings`;
    тот же ключ с другим payload даёт `idempotency_conflict`. Повтор
    `claim` с тем же ключом возвращает исходный Run, continuation и findings
    без второго Run; повтор после следующего review/рестарта handler
    возвращает сохранённый старый ответ. Это верно для REST и MCP.
13. **AC-FND-13. Авторизация.** `summary` и findings доступны только
    принципалу проекта задачи: агент другого проекта получает
    `project_forbidden` на `task_get`, `task_claim` и Git handoff и не
    видит текст findings; без scope `tasks:read` `task_get` возвращает
    `forbidden`. Review без scope `review` отклоняется `forbidden`.
    Ошибки не содержат `summary` или `body` findings.
14. **AC-FND-14. Конкурентный claim.** Параллельные claim после
    `changes_requested` (в том числе разных агентов после истечения
    preference) создают ровно один активный Run; остальные получают
    `assignment_restricted`/`task_not_claimable` без второго continuation и
    без изменения findings.
15. **AC-FND-15. Generic claim.** `claim_next` без `task_id` для задачи в
    доработке возвращает тот же Run с continuation и findings, что и явный
    claim по `task_id`; отсутствие подходящей задачи не является ошибкой и
    не раскрывает findings.

## Тестовые сценарии

Индексы шагов: `POST /v1/tasks/{id}/review` = REST review; `task_review` =
MCP review; `POST /v1/claims` = REST claim; `task_claim` = MCP claim.
Подготовка каждого сценария: отдельная чистая БД через `testkit.New` с
миграциями, project и agents создаются через `taskmesh-admin`-эквивалент
(или store bootstrap), затем Task с `review_policy=required`. Если не указано
иное, review выполняется reviewer-агентом со scope `review`.

| ID | Предусловие | Шаги | Ожидаемый результат и где проверять |
|---|---|---|---|
| S-FND-01 | Task без `git_profile_id`, `review_policy=required`, `revision=R`; Run1 захвачен workerA и завершён `complete` с `outcome=success`; задача в `review`. | 1) `POST /v1/tasks/{id}/review` или `task_review`: `decision=changes_requested`, `summary="Исправить парсер"`, два finding: `severity=major, path=parser.go, line=42, body="теряется токен", required=true` и `severity=minor, path=parser.go, body="имя переменной", required=false`, `request_key="rev-1"`. 2) `GET /v1/tasks/{id}`. 3) MCP `task_get`. 4) Проверить `runs`. | 1) Ответ review `decision=changes_requested`, `review.findings` содержит 2 элемента; Task `status=ready`. 2-3) Оба чтения содержат `last_review.id == review.id`, `last_review.run_id == Run1.id`, `last_review.summary == "Исправить парсер"`, `last_review.findings` — оба finding с точными `id/severity/path/line/body/required`. 4) `task.revision == R`, `task.acceptance_criteria` не изменились; `run` Run1 остаётся `succeeded`; `run_git_handoff_get(run_id=Run1)` возвращает ошибку `git_result_required`, но сценарий доставки findings этим не блокируется. |
| S-FND-02 | Task без Git-профиля, `review_policy=required`, `revision=R`; Run1 workerA завершён, review `changes_requested` с summary S1 и findings F1; `preferred_agent_id=workerA`, `preferred_until` в будущем. | 1) `POST /v1/claims` с `task_id` и `request_key="claim-rework-1"` от workerA. 2) Проверить ответ и состояние БД. 3) В отдельной чистой БД с тем же предусловием выполнить MCP `task_claim` с `request_key="claim-rework-mcp"` от workerA и сравнить результат с шагом 1. | 1) `claimed=true`, `task.status=running`, `run.id != Run1.id`, `run.continuation_of == Run1.id`, `run.review_id == review.id`, `run.fencing_token > Run1.fencing_token`, `run.task_revision == R`; `continuation.summary == S1`, `continuation.findings` совпадают с F1 по `id` и полям; `handoff` отсутствует. 2) `task.revision == R`; ровно один активный Run; `run_git_handoff_get` не вызывался. 3) MCP-ответ эквивалентен REST-ответу шага 1 по `continuation_of`, `review_id`, `continuation.summary` и `continuation.findings`. |
| S-FND-03 | Task без Git-профиля; Run1 workerA завершён, review `changes_requested` с findings F1; `preferred_agent_id=workerA`, `preferred_until` в будущем; workerB — другой совместимый агент того же проекта. | 1) `POST /v1/claims` от workerB (`request_key="claim-b-early"`). 2) Симуляция истечения окна на реальном PostgreSQL: `UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id=...` (revision не менять). 3) `POST /v1/claims` от workerB (`request_key="claim-b-late"`). | 1) Отказ `assignment_restricted` (HTTP 409 / MCP structured error), Run не создан, в ответе нет `summary`/findings. 2) `task.revision` не изменилась; `preferred_until` в прошлом. 3) `claimed=true`, `run.agent_id=workerB`, `run.continuation_of=Run1.id`, `run.review_id=review.id`, `continuation.summary` и `continuation.findings` содержат F1; `run.task_revision == R`. |
| S-FND-04 | Task без Git-профиля; Run1 workerA завершён, `changes_requested` с F1; после review `assignment_policy=original_only`, `preferred_agent_id=workerA`; workerB совместим. | 1) Claim от workerB (`task_id`, новый `request_key`). 2) Симулировать `preferred_until` в прошлом SQL. 3) Повторный claim от workerB. 4) Claim от workerA. | 1) `assignment_restricted`, Run не создан, findings не раскрыты. 2) revision не меняется. 3) Снова `assignment_restricted`, Run не создан. 4) workerA успешно получает Run с `continuation_of=Run1.id`, `review_id`, `summary` и findings F1. |
| S-FND-05 | Проект с зарегистрированным `git_profile`; Task с `git_profile_id`, `base_commit=B0`; Run1 workerA с `handoff.result_ref=R1`, завершён `complete` с Git-манифестом (`base_commit=B0`, `head_commit=H1`); review `changes_requested`, `head_commit=H1`, summary и findings F1; `task.base_commit` стал `H1`. | 1) `GET /v1/runs/{Run1}/git-handoff` и MCP `run_git_handoff_get`. 2) Claim workerA (`POST /v1/claims`, `task_id`). 3) Проверить новый `handoff`. 4) Проверить старый Run1 и его handoff после claim. | 1) До claim handoff Run1 содержит `review.decision=changes_requested`, `findings` F1, `continuation_of` отсутствует (Run1 не rework), credentials отсутствуют. 2) Claim успешен; `run.continuation_of=Run1.id`, `run.review_id=review.id`; `continuation.findings` F1 и `continuation.summary`. 3) `handoff.base_commit=H1`, `handoff.result_ref != R1`, `handoff.result_ref` содержит `task_id` и новый `run_id`, `handoff.git_profile_id=profile.id`; старый `R1` не изменён. 4) `run_git_handoff_get(Run1)` по-прежнему отдаёт H1, R1, review и F1. |
| S-FND-06 | Task без Git-профиля (и отдельный прогон с Git-профилем), Run1 workerA завершён, задача в `review`. | 1) `POST /v1/tasks/{id}/review` с `decision=approved`, `summary="Принято"`, `findings=[]`, `request_key="rev-approve"`. 2) `GET /v1/tasks/{id}` и `task_get`. 3) `POST /v1/claims` с `task_id` и новым ключом от workerA. 4) Проверить число runs и review в БД. | 1) Task `status=done`; ответ review `decision=approved`; Run1 `succeeded`. 2) `last_review.decision=approved`, `last_review.summary="Принято"`, `last_review.findings=[]`; отсутствует активный continuation. 3) Claim отклонён (`task_not_claimable`/`invalid_state`), новый Run не создан, ответ не содержит findings rework. 4) `count(task_runs)=1`, `count(task_reviews)=1`. |
| S-FND-07 | Task без Git-профиля, `review_policy=required`, workers A и B в проекте. | Цикл 1: Run1 A → complete → changes_requested с summary S1 и findings F1 (`review_id=Rev1`); claim A → Run2; complete Run2 → changes_requested с summary S2 и findings F2 (`review_id=Rev2`), reviewer тот же или другой. Цикл 2: claim → Run3. Проверить `task_get`, claim Run3 и историю. | После цикла 1: `last_review.id=Rev1`, findings F1; Run2 `continuation_of=Run1`, `review_id=Rev1`. После цикла 2: `last_review.id=Rev2`, `summary=S2`, `findings=F2` (latest wins, F1 не присутствует в `last_review`); Run3 `continuation_of=Run2`, `review_id=Rev2`, `continuation.summary=S2`, findings F2; `preferred_agent_id=workerB` (агент Run2); Run3 `task_revision == task.revision == R`; в истории через `reviewstore.ByTask`/SQL обе review Rev1 и Rev2 с исходными summary и findings F1/F2 сохранены без изменений. |
| S-FND-08 | Task без Git-профиля, Run1 завершён, `review_policy=required`; до review `task.revision=R`, `instructions=I`, `acceptance_criteria=C`. | 1) Review `changes_requested` с findings. 2) `task_get`/`GET task`. 3) Claim → Run2. 4) `task_get` после claim. 5) Проверить `run.task_snapshot`. | На каждом шаге 2-4 `task.revision == R`, `instructions == I`, `acceptance_criteria == C`, `review.task_revision == R`, `run.task_revision == R`, `run.task_snapshot.revision == R`; счётчик ревизий/история не увеличились. После отдельного разрешённого `PATCH` в статусе `ready` с `expected_revision=R` возвращается `revision=R+1`; review старого Run остаётся с `task_revision=R`, а `last_review` не переписывает старую review (см. Q8). |
| S-FND-09 | Одинаковое состояние задачи (Run1 завершён, review `changes_requested` с двумя findings) подготовлено один раз в реальной БД; доступны HTTP handler и MCP server на том же PostgreSQL. | 1) Создать review через REST, прочитать `task_get` и `task_claim` через MCP и REST (каждый в своей выдаче/клоне состояния или через повторный сценарий на чистой БД). 2) Обратный прогон: review через `task_review` с явными `id` findings, прочитать REST `GET task`/`POST claims` и MCP. 3) Сравнить JSON-поля `last_review`, `summary`, `findings`, `continuation_of`, `review_id`. | Значения `last_review.id`, `run_id`, `decision`, `summary`, `findings[]` (`id`, `severity`, `path`, `line`, `body`, `required`) совпадают между REST и MCP; `continuation_of`, `review_id` и `continuation.findings/summary` совпадают; коды ошибок при отказе (например `assignment_restricted`) одинаковы. MCP `task_review` с переданными finding.id сохраняет эти id в `last_review.findings` и в `continuation.findings` (см. Q5). |
| S-FND-10 | Project P1 с Task и reviewer; AgentX другого проекта P2, AgentNoRead в P1 без scope `tasks:read`, AgentNoReview в P1 без scope `review`. В P1 есть `changes_requested` review с findings F1. | 1) `GET /v1/tasks/{id}` и MCP `task_get` от AgentX. 2) `POST /v1/claims` от AgentX. 3) `run_git_handoff_get`/REST handoff от AgentX (для Git-task). 4) `GET task` от AgentNoRead. 5) `task_review` от AgentNoReview. 6) Проверить тела ошибок. | 1) `project_forbidden` (или `not_found` в рамках принятой policy проекта), тело не содержит `summary`/findings. 2) `project_forbidden`, Run не создан. 3) `project_forbidden`. 4) `forbidden`. 5) `forbidden`, review не создан. 6) Ни в одном error `details`/`message` нет `body` или `summary` findings. |
| S-FND-11 | Task без Git-профиля, Run1 завершён, задача в `review`; включён replay после пересоздания handler на той же БД. | 1) `POST /v1/tasks/{id}/review` с `request_key="rev-idem"`, summary S, findings F1/F2; зафиксировать `review.id` и `finding.id`. 2) Повторить тот же запрос с тем же `request_key` и тем же payload. 3) Повторить `task_review` MCP с тем же ключом/payload в отдельной чистой БД (или тот же MCP-прогон). 4) Тот же ключ с изменённым `summary`/findings. 5) Пересоздать handler на той же БД и повторить шаг 2. 6) SQL: `count(*)` по `task_reviews` и `review_findings`. | 2) Ответ идентичен шагу 1: тот же `review.id`, тот же набор finding.id, summary и поля; Task остаётся `ready`, `revision=R`. 3) MCP-повтор не создаёт новый review/findings и не возвращает `idempotency_conflict`; возвращает тот же сохранённый ответ (см. Q5). 4) `idempotency_conflict`, исходные review/findings не изменены. 5) Тот же сохранённый ответ. 6) Одна строка `task_reviews` и ровно 2 строки `review_findings` для неё. |
| S-FND-12 | Task без Git-профиля; Run1 завершён, review `changes_requested` с F1; задача `ready`. | 1) Claim workerA с `request_key="claim-idem"` → Run2; записать Run2.id, continuation_of, review_id, findings. 2) Повторить claim с тем же ключом и payload. 3) Пересоздать handler/сервис на той же БД и повторить шаг 2. 4) Завершить Run2, выполнить второй review `changes_requested` с F2, затем повторить старый claim-запрос шага 2. 5) SQL: число runs. | 2) Возвращается тот же Run2 (тот же id, fencing token, continuation_of, review_id, findings F1); новых Run и событий нет. 3) После рестарта — тот же сохранённый ответ Run2, не F2. 4) Старый ключ возвращает сохранённый ответ с F1 (не пересчитывает continuation по последнему review Rev2); Task-revision и Run2 не мутируют. 5) `count(task_runs)=2` (Run1 и Run2), Run3 не создан шагом 4. |
| S-FND-13 | Task без Git-профиля, Run1 завершён, review `changes_requested` с findings F1; `assignment_policy=prefer_original`, `preferred_until` истёк; workers A и B совместимы. | 1) Одновременно запустить N (например 10) `POST /v1/claims` на одну Task с разными `request_key` от A и B (реальные goroutines/соединения с PostgreSQL). 2) Собрать ответы. 3) Проверить БД. | Ровно один ответ `claimed=true`; ровно один новый активный Run (Run2) с `continuation_of=Run1.id`, `review_id`, F1; остальные ответы — отказ `task_not_claimable` или `assignment_restricted` без findings; в `task_runs` нет двух активных Run; findings не продублированы и не изменены. |
| S-FND-14 | Task без Git-профиля, Run1 завершён, задача в `review`. | 1) Review `changes_requested` с `summary=""` и `findings=[]` (пустой список). 2) `task_get`, затем claim. 3) Отдельная задача: review с 3 findings, у одного отсутствуют `path`/`line`, у другого `required=false`, `severity="critical"`; прочитать `task_get` и claim. 4) Повторить чтение `task_get` дважды. | 1-2) `last_review.findings` — пустой массив `[]` (не `null`/не отсутствует поле), `summary == ""` или строковое значение без паники; claim возвращает `findings: []` и не падает. 3) Все 3 finding присутствуют с точными значениями; отсутствующие `path`/`line` не превращаются в мусор (опущены или нулевые по контракту), `required` сохраняется. 4) Оба чтения дают одинаковый набор и порядок. |
| S-FND-15 | Task без Git-профиля, Run1 завершён, review `changes_requested` с F1; кроме неё в очереди есть другая готовая задача с более высоким приоритетом или та же задача — проверить оба варианта. | 1) `POST /v1/claims` без `task_id` (claim next) от workerA. 2) MCP `task_claim` без `task_id` в отдельной чистой БД с тем же состоянием. 3) Проверить, что claim next не выбирает задачи без продолжения с пустыми findings вместо нужной. | Если выбрана задача в доработке, ответ содержит `claimed=true`, Run с `continuation_of=Run1.id`, `review_id`, `summary` и findings F1; если выбрана другая задача, её ответ не содержит findings F1 и не мутирует задачу доработки. Claim next без подходящих задач даёт `claimed=false`/204 без ошибки и без findings. |
| S-FND-16 | Git-задача с профилем: Run1 workerA завершён (`head=H1`), review Rev1 `changes_requested` с F1; Run2 workerA завершён (`head=H2`), review Rev2 `changes_requested` с F2. | 1) `run_git_handoff_get(Run1)`. 2) `run_git_handoff_get(Run2)`. 3) Claim → Run3. 4) Проверить `handoff` Run3 и `task_get`. | 1) Handoff Run1 всё ещё содержит Rev1/F1, `head=H1`, старую `result_ref` R1, `review` Rev1. 2) Handoff Run2 содержит Rev2/F2, `H2`, R2, `continuation_of=Run1`. 3-4) Run3 `handoff.base_commit=H2`, `result_ref` новая R3, `continuation_of=Run2`, `review_id=Rev2`, `continuation.summary` и findings F2; `last_review=Rev2`; credentials нигде нет. |
| S-FND-17 | Task без Git-профиля, Run1 завершён, задача в `review`; MCP server и HTTP handler на одной БД (или два одинаковых чистых прогона). | 1) MCP `task_review` с `request_key="mcp-rev-1"`, summary S, findings с явными `id="f-1"`,`id="f-2"`. 2) `task_get` MCP и REST `GET /v1/tasks/{id}`. 3) `task_claim` MCP и REST `POST /v1/claims` (на одинаковом состоянии/после пересоздания состояния). 4) `task_get` после claim. | 1) Review сохранён с `findings[].id = "f-1","f-2"` (или другой согласованный контракт Q5), summary S. 2) Оба транспорта возвращают одинаковые `last_review`. 3) Оба возвращают одинаковые `continuation_of`, `review_id`, `continuation.summary` и findings с теми же `id`. 4) `task.revision` не изменилась. |
| S-FND-18 | Task без Git-профиля, Run1 завершён; reviewer создал `changes_requested` Rev1 с F1 (`request_key="k1"`). | 1) Повторный `review` с тем же `request_key="k1"` и тем же payload от другого reviewer/агента (или после claim/rework). 2) Проверить `last_review` и `reviewstore.ByID(Rev1)`. | Повтор возвращает сохранённую Rev1 (reviewer_id первого вызова, summary и findings F1), не создаёт Rev2 и не меняет `last_review` на другую review; count `task_reviews` не растёт. |

## Негативные сценарии

| ID | Ситуация | Ожидание | Где проверить |
|---|---|---|---|
| N-FND-01 | Агент другого проекта читает задачу или делает claim | `project_forbidden`, нет Run, в ответе нет findings/summary | REST и MCP `task_get`/`task_claim`; SQL `count(task_runs)` |
| N-FND-02 | Агент того же проекта без `tasks:read` вызывает `task_get`; агент без `review` вызывает review | `forbidden`; состояние и review не созданы | HTTP/MCP status/error.code; SQL `task_reviews` |
| N-FND-03 | Другой совместимый агент делает claim при `prefer_original` до `preferred_until` | `assignment_restricted`; Run не создан; findings не возвращены | ответ claim; `task_get` показывает прежнего `preferred_agent_id` |
| N-FND-04 | Другой агент делает claim при `original_only` после истечения времени | `assignment_restricted`; Run не создан; findings не раскрыты | ответ claim; SQL `task_runs` |
| N-FND-05 | Задача `done` после `approved`; повторный claim | `task_not_claimable` или `invalid_state`; новый Run и continuation-findings не созданы | ответ claim; SQL `task_runs`; `task_get.last_review.findings=[]` |
| N-FND-06 | Повтор review с тем же `request_key`, но изменённым `summary` или составом findings | `idempotency_conflict`; исходные review/findings не изменены, `last_review` не изменился | ответ review; `reviewstore.ByID`; SQL count |
| N-FND-07 | Review с `task_revision` не равной текущей revision (например, после PATCH задачи) | `invalid_state` (или `revision_conflict` по действующему контракту), review/findings не создаются | ответ review; SQL `task_reviews`/`review_findings` |
| N-FND-08 | Содержательный PATCH в `review` или `running` во время цикла доработки | `invalid_state`, `task.revision` и `last_review` не меняются; старый Run не может завершить новую revision | ответ PATCH; `task_get`; ответ complete старого Run |
| N-FND-09 | Старый Run после `changes_requested` пытается `complete` с новым `request_key`; exact replay старого `complete` | Новый ключ отклонён (`lease_lost`/`invalid_state`/`stale_fencing_token` по текущей семантике), Task/review не изменены; exact replay возвращает сохранённый historical response без мутации | ответы REST/MCP; `task_get`; SQL `task_runs` |
| N-FND-10 | `run_git_handoff_get` для Run задачи без Git-профиля | `git_result_required`; это не мешает `task_get` и claim отдавать findings | MCP error.json и REST error; `task_get`/claim |
| N-FND-11 | Несуществующий `task_id`/`run_id` в `task_get`/claim/handoff | `not_found` или `task_not_claimable` с reason `task_not_found`; в `details` нет findings/summary | error.code/details REST и MCP |
| N-FND-12 | Два одновременных claim с одинаковым `request_key` и одинаковым payload после изменения review | Один Run и один сохранённый ответ; второй клиент получает тот же Run/continuation с F1 (или `idempotency_conflict` только если payload/key действительно конфликтует), нет двух Run и дублей findings | реальный PostgreSQL, ответы claim, SQL counts |
| N-FND-13 | MCP `task_review` с тем же `request_key`/payload, но сервер генерирует новые finding.id | Не должно быть `idempotency_conflict` и дублей review/findings; либо MCP принимает клиентские id, либо fingerprint канонизируется — контракт фиксируется в Q5 | MCP повтор, SQL count, `last_review.findings[].id` |
| N-FND-14 | Попытка получить findings через `event_list`/`GET /v1/events` агентом другого проекта или без project membership | События проекта недоступны (`project_forbidden`/`forbidden`), findings не утекают через события | фильтр event list; SQL events count |

## Открытые вопросы

1. **Q1. Точный контракт полей.** Где именно размещать continuation в ответе
   claim: отдельный объект `continuation` верхнего уровня, поле `run.continuation`
   или дублирование в `task`/`run`? Должен ли `continuation` содержать
   `summary` и `findings` полностью или ссылку на `last_review`? В
   `task_get` `last_review` — это верхний уровень ответа
   `{task, diagnostics, dependencies, runs, last_review}` или поле `task`?
   До ответа на вопрос тесты должны зафиксировать единый путь для REST и
   MCP; иначе парный тест S-FND-09 неоднозначен.
2. **Q2. `last_review` после `approved` и при нескольких решениях.** Должен
   ли `last_review` всегда означать последний review любого decision (тогда
   после `approved` findings пустые), или только последний
   `changes_requested`, пока Task не `done`? Нужно ли хранить в `last_review`
   `review_id` approved, чтобы работник понимал, что доработка принята?
3. **Q3. История review для задачи без Git-профиля.** Публичного endpoint
   списка review сейчас нет: `task_get` отдаёт только последний review, а
   `run_git_handoff_get` требует Git-профиль. Проверять «история сохранена»
   через `reviewstore.ByTask`/SQL или добавить публичное чтение истории
   review в `task_get`/отдельный endpoint? От этого зависит, какой
   контракт может проверить harness.
4. **Q4. Источник времени для `preferred_until` в тестах.** Нужен ли
   тестовый seam (инъектируемые часы/настраиваемое окно
   `DefaultPreferredWindow`) или допустима SQL-симуляция истечения
   `preferred_until` без изменения `revision`? Сейчас окно 30 минут, и
   acceptance-тест не может реально ждать.
5. **Q5. MCP findings.id и идемпотентность review.** REST принимает
   `finding.id` от клиента, а текущий MCP `task_review` генерирует новый
   `NewReviewFindingID()` и игнорирует переданный `id`. При повторе с тем же
   `request_key` fingerprint может измениться из-за новых id и дать
   `idempotency_conflict` вместо replay. Нужно решить: MCP принимает
   клиентские id (как REST) или fingerprint канонизирует findings без
   сгенерированных id. Тест S-FND-09/S-FND-11/S-FND-17 зависит от выбора.
6. **Q6. Публикация findings в событиях.** Должен ли `task.reviewed`
   содержать `summary`/`findings`, или события остаются metadata-only
   (только decision/review_id), а findings доставляются только через
   `task_get`/claim? Если события содержат findings, нужен ли отдельный
   тест на отсутствие утечки и на лимит payload.
7. **Q7. Пустые findings и валидация.** Разрешён ли `changes_requested` с
   `findings=[]` и пустым `summary`? Должно ли поле findings быть `[]` или
   может отсутствовать (`omitempty`)? Нужна ли валидация `severity`, `body`,
   `required` и уникальности `finding.id` в рамках одного review?
8. **Q8. Связь `last_review` с новой revision.** Если после `changes_requested`
   Task переведена в `ready` и разрешённым PATCH изменены
   `instructions`/`acceptance_criteria` (revision `R+1`), должен ли
   `last_review` оставаться от review revision `R` (и показывать
   `task_revision=R`) или скрываться/помечаться устаревшим? Сейчас
   `review.task_revision` immutable, а новый claim получит `R+1`.
9. **Q9. Ограничение доступа к findings при claim без `tasks:read`.** Claim
   требует scope `tasks:execute`; должен ли ответ claim с findings требовать
   также `tasks:read` или достаточно членства в проекте? Нужно
   зафиксировать, чтобы S-FND-10 и N-FND-02 проверяли один и тот же
   ожидаемый код.
10. **Q10. Порядок findings.** Нужно ли сохранять порядок findings в
    порядке массива запроса review или достаточно стабильного порядка по
    `finding.id` (сейчас `reviewstore` читает `ORDER BY finding_id`)?
    Сценарии S-FND-10/S-FND-14 сравнивают по `id`; если важен порядок
    отображения, его надо закрепить в контракте.

## Точки расширения тестов и трассировка

- `tests/acceptance/acceptance_test.go`: существующий
  `TestReworkAfterChangesRequested` и `TestGitHandoffWithDependency` —
  расширить/добавить парные сценарии S-FND-01..S-FND-08, S-FND-13..S-FND-16
  в стиле `newScenario(t)` на реальном PostgreSQL без транспорта.
- `internal/mcpserver/server_test.go`, `internal/mcpserver/server_replay_test.go`:
  MCP-паритет `task_get`, `task_review`, `task_claim` и replay после
  пересоздания handler (S-FND-09, S-FND-11, S-FND-17, N-FND-13).
- `internal/httpapi/http_test.go`: REST-паритет, структура `last_review`,
  `continuation`, ошибки авторизации и replay (S-FND-09, S-FND-10,
  S-FND-11).
- `internal/service/claim/service_test.go`: continuation/findings в
  claim, назначение preference после цикла A → B, original_only,
  конкурентный claim (S-FND-02..S-FND-04, S-FND-07, S-FND-13).
- `internal/service/githandoff/service_test.go`:
  `TestBuildContinuationPrefersTheReviewedAgent` — расширить проверкой
  findings/summary и сохранением Git handoff (S-FND-05, S-FND-16).
- `internal/store/postgres/reviewstore/reviewstore_test.go`: точность
  хранения findings, `ByTask`/`ByTaskTx` история и порядок, отсутствие
  дублей при replay (S-FND-07, S-FND-11, S-FND-14, S-FND-18).
- `tests/contract/contract_test.go` и `api/openapi.yaml`: после фиксации Q1
  добавить поля `last_review`/`continuation` в контракт и проверить
  расхождение документа и handler.
