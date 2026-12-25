# TaskMesh — план реализации MVP v0.1

- **Дата:** 2026-12-01.
- **Статус:** план зафиксирован; MVP реализован и влит в `main`. Трассировка критериев приёмки — в [ACC_TRACEABILITY.md](ACC_TRACEABILITY.md); часть критериев требует внешнего контура (реальные Git hosts, stock-клиенты).
- **Нормативный контракт:** [SPEC.md](SPEC.md).
- **Архитектурные решения:** [DECISIONS.md](DECISIONS.md).
- **Язык реализации:** Go `1.27+`, reference toolchain `1.27.4`.

Этот документ разбивает MVP на атомарные задачи для будущих workers. Он не разрешает начинать реализацию автоматически и не заменяет спецификацию.

## 1. Что считается атомарной задачей

Задача атомарна, если она:

1. имеет одну проверяемую цель и одного владельца;
2. зависит только от явно перечисленных задач;
3. после интеграции зависимостей оставляет build и существующие тесты зелёными;
4. включает собственные тесты и не требует скрытой доработки другим worker;
5. имеет ограниченный file ownership;
6. не меняет нормативную спецификацию без отдельного решения;
7. завершается отдельным коммитом и может быть независимо проверена reviewer.

Атомарность не означает искусственное дробление на отдельные функции. Транзакционный claim, например, должен быть реализован как одна цельная задача, а не как несколько промежуточно небезопасных вариантов.

## 2. Правила выполнения в будущем

- Каждая задача выполняется в отдельном Git worktree и на ветке `imp-<id>-<short-name>`.
- Worker тестирует и коммитит, но не пушит и не мержит.
- Мерж выполняется только после всех зависимостей и integration gate.
- При красных тестах tail возвращается тому же worker; другой worker не исправляет код мимо него.
- Изменения `docs/SPEC.md` внутри implementation-задач запрещены, кроме синхронизации фактической документации без изменения требований.
- Нельзя начинать задачу с незакоммиченными или незамерженными зависимостями.
- Точные API сторонних библиотек проверяются через актуальную документацию до реализации.

### Единые владельцы конфликтных поверхностей

| Поверхность | Владелец | Правило |
|---|---|---|
| `api/openapi.yaml` и generated bindings | IMP-003 | Полный MVP contract создаётся один раз; изменения только через отдельную согласованную integration-задачу |
| `migrations/` | IMP-101 | Вся MVP-схема создаётся одной согласованной миграцией; параллельные миграции запрещены |
| Claim/takeover state machine | IMP-204 | Другие workers не переписывают алгоритм |
| Run transition helpers | IMP-205, IMP-206 | Сначала общий ownership/transaction protocol, затем terminal transitions |
| Composition root | IMP-401, IMP-501; финальная сборка — IMP-507 | Каждый transport module предоставляет отдельную `Register...` функцию/файл; финальная регистрация выполняется только в IMP-507 |
| Deployment baseline | IMP-601 | Другие задачи не редактируют те же Compose/Caddy files |

## 3. Целевая структура репозитория

Структура является ориентиром для file ownership, а не требованием создавать пустые placeholders:

```text
api/openapi.yaml
cmd/
  taskmesh-server/
  taskmesh-mcp/
  taskmesh-admin/
internal/
  app/
  auth/
  config/
  domain/
  service/
  store/postgres/
  httpapi/
  mcpapi/
  artifacts/
migrations/
deploy/
scripts/
tests/
docs/
```

Код не создаётся на этапе планирования.

## 4. Общий Definition of Done для каждой задачи

- [ ] Все зависимости влиты в базовую ветку worktree.
- [ ] Реализован только scope задачи.
- [ ] Добавлены или обновлены тесты из критериев задачи.
- [ ] `gofmt` применён к изменённым Go files.
- [ ] `go test ./...` проходит.
- [ ] `go test -race ./...` проходит, если затронут Go runtime code.
- [ ] PostgreSQL integration tests запускаются на реальной БД, если затронут persistence/domain transaction code.
- [ ] `git diff --check` проходит.
- [ ] Нет secrets, незапрошенных generated artifacts или harness-specific branches.
- [ ] Коммит содержит ID задачи в subject.
- [ ] В результате указаны commit SHA, запущенные команды и известные ограничения.

## 5. Dependency graph и волны

Ниже — **упрощённая схема основных путей**, а не полный источник зависимостей. Нормативны только поля `Зависимости` в карточках задач.

```text
IMP-001 → IMP-002 → IMP-003 → IMP-506
    │                   │
    │                   └── OpenAPI contract
    └── IMP-102 → IMP-101 → IMP-103
                    │
                    ├── IMP-104 → IMP-201
                    ├── IMP-105
                    └── IMP-106
                         │
              IMP-202 + IMP-203 + IMP-208
                         │
                  IMP-204 → IMP-205
                    ┌────────┴────────┐
                 IMP-206           IMP-301
                    │
                 IMP-207

REST modules: IMP-401 → IMP-402/403/404/405 ─┐
MCP modules:  IMP-501 → IMP-502/503/504 ──────┼→ IMP-507
MCP client:   IMP-501 → IMP-505               │
                                              ├→ IMP-601 → IMP-602
Domain acceptance: IMP-701                    │
                                              └→ IMP-702
Compatibility: IMP-703 + IMP-704 → IMP-705 ─┐
Git handoff:  IMP-707 ────────────────────────┼→ IMP-706
REST/domain acceptance: IMP-701 + IMP-702 ────┘
```

### Волны

| Волна | Задачи | Параллельность |
|---|---|---|
| W0 | IMP-001 | Последовательно |
| W1 | IMP-002, IMP-102 | Параллельно после W0 |
| W2 | IMP-003, IMP-101 | Параллельно: IMP-003 ждёт IMP-002; IMP-101 ждёт IMP-002 и IMP-102 |
| W3 | IMP-103, IMP-104, IMP-105, IMP-106, IMP-506 | Параллельно после своих зависимостей W1/W2 |
| W4 | IMP-201, IMP-202, IMP-203, IMP-208, IMP-401 | По зависимостям, частично параллельно; IMP-208 ждёт IMP-202 |
| W5 | IMP-204 → IMP-205 | Строгий последовательный core path |
| W6 | IMP-206, IMP-301, IMP-501 | Параллельно после IMP-205; IMP-501 ждёт также IMP-401/506 |
| W7 | IMP-207, IMP-402, IMP-403, IMP-502, IMP-505 | По зависимостям |
| W8 | IMP-404, IMP-405, IMP-503, IMP-504 | Независимые module files; composition root не редактируется |
| W9 | IMP-507, IMP-701 | Финальная wiring и domain acceptance независимы |
| W10 | IMP-601, IMP-702 | Deployment после wiring; REST acceptance после wiring и IMP-701 |
| W11 | IMP-602, IMP-703, IMP-704 | Параллельно на независимых окружениях после IMP-601 |
| W12 | IMP-705, IMP-707 | Clean profiles и multi-host Git acceptance параллельно на независимых окружениях |
| W13 | IMP-706 | Финальный release gate после IMP-701–705 и IMP-707 |

Волны описывают максимально допустимую параллельность, а не обязательство запускать все задачи одновременно.

---

## 6. Foundation

### IMP-001 — Инициализация Go module и quality gates

**Зависимости:** нет.

**Scope:** `go.mod`, minimal repository tooling, `cmd/`, базовый test setup, CI/check commands.

**Реализовать:**

- Go module и три entrypoint layout без бизнес-логики;
- команды format/test/race/integration;
- минимальный build smoke для server, MCP client и admin CLI;
- документированный способ запуска проверок.

**Критерии:**

- чистый checkout собирается Go `1.27.4`;
- `go test ./...` и `go test -race ./...` проходят;
- нет placeholder API responses или ложных health checks.

**Spec:** §28.

### IMP-002 — Domain primitives и стабильные ошибки

**Зависимости:** IMP-001.

**Scope:** `internal/domain/`, unit tests.

**Реализовать:**

- ID/type definitions для Project, Agent, Task, Run, Artifact, GitHandoff, Review и ReviewFinding;
- enums statuses, execution/review/workspace policies, verification levels и assignment policies `any/prefer_original/original_only`;
- stable domain error codes из SPEC;
- чистые helpers для разрешённых status transitions без persistence;
- request fingerprint value object с target resource IDs.

**Критерии:**

- table tests покрывают разрешённые и запрещённые transitions;
- ошибки имеют machine-readable codes;
- domain package не зависит от HTTP, MCP или PostgreSQL.

**Spec:** §5, §9–11, §17, §20.

### IMP-003 — Полный OpenAPI v1 contract и generated bindings

**Зависимости:** IMP-001, IMP-002.

**Scope:** `api/openapi.yaml`, generation tooling, generated API bindings, schema tests.

**Реализовать:**

- все REST routes, request/response schemas и error codes из SPEC;
- request key headers/fields, resource IDs, cursors, workspace bindings;
- Git handoff manifest, project profile IDs, unique result refs, review findings, continuation/assignment fields и Git bundle metadata;
- `GET /v1/runs/{id}/git-handoff` и эквивалентный `run_git_handoff_get` read model без credentials;
- artifact multipart/download contract;
- health endpoints;
- generated bindings или другой выбранный contract-enforcement mechanism;
- universal agent protocol document reference.

**Критерии:**

- OpenAPI проходит validation;
- contract содержит все endpoints §20;
- generation воспроизводима и не требует ручной правки generated files;
- contract tests доказывают отсутствие расхождения routes/schemas.

**Spec:** CONN-002/004/005, §20, MCP parity reference, ACC-002.

### IMP-506 — Harness-neutral agent protocol

**Зависимости:** IMP-003.

**Scope:** `docs/AGENT_PROTOCOL.md`, text template для MCP instructions.

**Реализовать:**

- универсальные инструкции create/list/claim/heartbeat/progress/complete/fail/block/release;
- request-key discipline и сохранение run_id/fencing token;
- workspace binding и advisory-lock ограничения;
- поведение при `lease_lost`, cancel и потере ответа;
- artifact limits и self-reported result semantics;
- Git handoff: base/head SHA, уникальная result ref, reviewer/dependency/rework flow и bundle fallback без credentials в payload;
- ни одной инструкции, специфичной для OpenCode/Qwen/Pi.

**Критерии:**

- HTTP-only agent может выполнить lifecycle по документу и OpenAPI;
- MCP server может использовать тот же текст без изменения смысла;
- документ не требует plugin/wrapper.

**Spec:** CONN-005/006/009, LEASE-009, MCP-005, ACC-014.

---

## 7. Persistence и базовый server

### IMP-101 — Полная PostgreSQL MVP-схема

**Зависимости:** IMP-102, IMP-002.

**Scope:** `migrations/`, schema validation tests.

**Реализовать одну согласованную миграцию:**

- projects, project_git_profiles, agents и token hashes;
- tasks, dependencies, runs, run_git_results, task_reviews и review_findings;
- unique result refs, continuation/review links, assignment preference fields и integrity constraints;
- workspace/resource locks;
- events, artifacts, idempotency records;
- indexes, foreign keys и partial unique active-run constraint;
- request fingerprint, task snapshots и failure budget fields;
- timestamps на основе server/DB time.

**Критерии:**

- migrate up/down или documented forward-only recovery работает на пустой БД через общий harness IMP-102;
- constraints напрямую запрещают два active Runs;
- schema покрывает все поля, необходимые §22, без декоративных неиспользуемых таблиц;
- повторный migration check идемпотентен согласно выбранному goose workflow.

**Spec:** §9–16, §19, §22.

### IMP-102 — PostgreSQL integration test harness

**Зависимости:** IMP-001.

**Scope:** `internal/store/postgres/testkit` или `tests/testkit`, integration test runner.

**Реализовать:**

- изолированную temporary PostgreSQL database/schema на test;
- deterministic cleanup и parallel-test safety;
- применение caller-supplied migration directory; self-test использует собственную минимальную test fixture migration и не зависит от будущей production-схемы;
- helpers для frozen DB time и generic database fixtures; domain-specific projects/agents/tasks fixtures добавляются владеющими ими задачами после IMP-101;
- пропуск integration tests только при явно заданном short/unit-only режиме, не молча в release gate.

**Критерии:**

- два параллельных test packages не конфликтуют;
- failed test не оставляет процессы/БД;
- release integration command падает, если PostgreSQL недоступен.

**Spec:** AGENTS checks, §30.

### IMP-103 — Configuration, structured logging, health/readiness

**Зависимости:** IMP-101, IMP-102.

**Scope:** `internal/config`, logging, basic server lifecycle, `/healthz`, `/readyz`.

**Реализовать:**

- validated server/database/artifact/auth limits configuration, включая event size/rate/per-Run quotas;
- graceful shutdown;
- structured logging с correlation fields;
- liveness без зависимости от БД и readiness с реальной DB ping/migration check;
- request/body/timeout limits без секретов в logs.

**Критерии:**

- invalid config падает до открытия listener;
- shutdown не обрывает active DB transactions без grace policy;
- readiness реагирует на недоступную БД;
- tests не выводят credentials.

**Spec:** SEC-005/007, §27.

### IMP-104 — Projects, agents, bearer auth и authorization

**Зависимости:** IMP-101, IMP-102, IMP-002.

**Scope:** `internal/auth`, corresponding PostgreSQL repositories, middleware-independent auth service.

**Реализовать:**

- создание/чтение project и agent, настройку scopes/capabilities; update/delete semantics сверх SPEC не добавляются;
- регистрацию project Git remote profiles и host allowlist без credentials в payload;
- secure token generation, hashing, rotation и revocation;
- project allowlists, scopes, capabilities и `managed_execution`;
- единый principal для REST и MCP;
- auth unit/integration tests.

**Критерии:**

- raw token хранится только как одноразовый command output, не в БД/logs;
- revoked token отклоняется;
- cross-project и cross-agent access запрещены;
- capability narrowing невозможно обойти через client input.

**Spec:** SEC-001–004/008, ACC-012.

### IMP-105 — Transactional idempotency store

**Зависимости:** IMP-101, IMP-102, IMP-002.

**Scope:** `internal/store/postgres/idempotency.go`, service helpers, tests.

**Реализовать:**

- scoped request keys для всех команд §19;
- canonical fingerprint с operation, target IDs и payload;
- stored full responses;
- reservation/unique constraint для concurrent same key;
- replay до active/fencing checks;
- conflict и transient-retry behavior.

**Критерии:**

- concurrent same key вызывает не более одной domain callback;
- same key/different resource возвращает `idempotency_conflict`;
- replay доступен после рестарта service;
- не возникает response от чужого Task/Run/Artifact.

**Spec:** IDEM-001–005, CLAIM-009, ACC-007/017/023.

### IMP-106 — Task, dependency, event и Run persistence

**Зависимости:** IMP-101, IMP-102, IMP-002.

**Scope:** отдельные PostgreSQL repositories для tasks/dependencies/runs/events, Git results/reviews/findings и read-only artifact metadata.

**Реализовать:**

- CRUD persistence и cursor pagination;
- immutable Run task snapshots;
- parent links и dependency records;
- optimistic `expected_revision`;
- atomic event cursors;
- фильтры и scheduling diagnostics;
- DB-time helpers;
- persistence immutable Git result manifests, Review records/findings и continuation links;
- read-only artifact metadata repository и transaction-scoped validator для Complete: artifact finalized и принадлежит тому же Run; file I/O и artifact creation остаются в IMP-301.

**Критерии:**

- cursor pagination стабилен при параллельных inserts;
- stale revision отклоняется;
- Run snapshot не меняется после Task update;
- validator на fixture records отклоняет unfinalized, чужой и other-Run artifacts без зависимости от IMP-301;
- repository tests работают на реальном PostgreSQL.

**Spec:** §9–12, §20, §22, ACC-011.

---

## 8. Domain services

### IMP-201 — `taskmesh-admin` bootstrap и credential lifecycle

**Зависимости:** IMP-104, IMP-103.

**Scope:** `cmd/taskmesh-admin`, admin application service, CLI docs/tests.

**Реализовать:**

- bootstrap project/agent на чистой БД;
- создание дополнительных projects/agents;
- регистрацию и чтение project Git remote profiles/host allowlist без credentials в arguments/logs;
- scopes/capabilities setup;
- token rotation/revocation;
- одноразовый token output без logging;
- no direct SQL requirement для оператора.

**Критерии:**

- clean-database test создаёт identity и подтверждает её через auth service; полный HTTP/MCP bootstrap проверяется позже в IMP-705;
- повторный bootstrap не создаёт неоднозначные identities и не печатает старый token;
- optional `agentctl` не требуется.

**Spec:** §8.1, SEC-001, ACC-021.

### IMP-202 — Task commands: create/read/update/list/subtasks/dependencies

**Зависимости:** IMP-104, IMP-105, IMP-106.

**Scope:** task application service и PostgreSQL integration tests.

**Реализовать:**

- create/update/list/get/subtask;
- request-key create/update;
- validation project/capabilities/policies/lease/resources;
- dependency cycle detection;
- revision rules и запрет substantive PATCH в running/review;
- scheduling diagnostics, включая managed-only reason;
- parent/dependency semantics без implicit readiness;
- transaction-scoped Dependency Propagation service для последующих transitions: `done` переводит eligible потомков `pending → ready`, `failed/cancelled` рекурсивно блокирует потомков, explicit operator `blocked` сохраняется до resolve; service принимает текущую DB transaction и записывает audit events, но не создаёт Runs.

**Критерии:**

- create/update replay матрица проходит;
- running/review PATCH возвращает `invalid_state`;
- dependency cycle невозможен при concurrent updates;
- propagation service на прямых и транзитивных fixtures проверяет done/failed/cancelled outcomes и сохранение operator hold без обращения к IMP-204+;
- `task_get/list` показывают managed scheduling diagnostics без вызова ещё не реализованного claim; explicit/generic claim проверяются в IMP-204/403/502.

**Spec:** §9, DEP-001–005, CLAIM-010, RESULT-006, ACC-002/011/022/023.

### IMP-203 — Workspace и exclusive resource lock manager

**Зависимости:** IMP-105, IMP-106.

**Scope:** lock service, PostgreSQL lock protocol и race tests.

**Реализовать:**

- `host_id + workspace_id` read/write locks;
- serialization по workspace key между разными Tasks;
- exclusive resources в детерминированном порядке;
- release при каждом выходе Run из active;
- conflict reasons `workspace_busy/resource_busy`;
- без долгоживущих PostgreSQL advisory locks между requests.

**Критерии:**

- write/write, write/read и read/write races не нарушают compatibility;
- compatible reads параллельны;
- непосредственный release primitive освобождает locks идемпотентно; реальные outcomes проверяются после появления соответствующих transitions: success/fail/block/release в IMP-206, cancel/recovery в IMP-207, полная матрица включая takeover — в IMP-701;
- constraint/protocol нельзя обойти разными Task rows.

**Spec:** WS-001–006, RES-001–006, ACC-009/010.

### IMP-208 — Git handoff, dependency inputs и continuation service

**Зависимости:** IMP-104, IMP-106, IMP-202.

**Scope:** `internal/service/git_handoff*`, domain validation и real PostgreSQL tests без provider-specific network code.

**Реализовать:**

- validation project Git profiles, full base/head SHA и host allowlist;
- `PrepareRunHandoff` для claim: на вход получает уже allocated Run ID из IMP-204 и формирует immutable Git snapshot/unique result ref; Run ID, fencing и ref выделяются/сохраняются только claim transaction;
- `ValidateGitResult` для Complete: server-known profile/ref/base snapshot/head format/uniqueness, delivery и same-Run bundle artifact; self-reported status без ложных ancestry/fetchability/checks claims;
- reviewer handoff public read model с source/result profile, refs, continuation/findings, input results и integration manifest;
- `BuildContinuation` после changes requested: только previous Run/review/base/findings и assignment preference; новый Run ID/fence/ref здесь не создаются;
- каждый continuation устанавливает `preferred_agent_id = reviewed_run.agent_id` и `continuation_of = reviewed_run.id`;
- dependency input resolution: один done Git input → его head как base; несколько прямых Git inputs требуют registered self-reported integration manifest с exact input Runs/target base; non-Git dependencies в manifest не входят;
- server-side manifest composition validation без попытки доказать ancestry/checks по одному SHA;
- Git bundle metadata: server-issued result ref, finalized same-Run artifact ID и self-contained requirement; фактический clean-repo fetch проверяется reviewer acceptance;
- никаких GitHub/SourceCraft SDK в domain service и никакого automatic merge.

**Критерии:**

- GitHub и SourceCraft profiles проходят один validation/read-model path на fixtures;
- arbitrary remote, malformed SHA, duplicate result ref, base-snapshot mismatch и неверный manifest composition отклоняются без network access;
- continuation fixtures содержат reviewed Run/review/base/findings/assignment и не выделяют Run ID/fence/ref;
- resolver fixtures различают Git/non-Git/transitive inputs и возвращают `integration_commit_required` без manifest; это service-level result, не тест будущего claim;
- claim assignment/rejection проверяются в IMP-204, старый Complete и failure budget — в IMP-207/701, реальные same/other/offline и ancestry/checks — в IMP-707.

**Spec:** GIT-001–010, REWORK-001–005, ACC-024–028.

### IMP-204 — Атомарный claim, scheduling, takeover и fencing

**Зависимости:** IMP-202, IMP-203, IMP-105, IMP-208.

**Scope:** claim service, task-row transaction protocol, real PostgreSQL concurrency tests.

**Реализовать:**

- explicit claim и `claim_next`;
- `FOR UPDATE SKIP LOCKED`, filters `available_at`, dependencies/capabilities/policy;
- enforcement `any/prefer_original/original_only` по DB time с `assignment_restricted` для explicit claim и skip для generic claim;
- no substitution для explicit Task;
- expired-run takeover, `failed_attempts` и terminal budget behavior;
- fencing sequence и immutable Run snapshot;
- workspace/resource acquisition;
- обязательный `PrepareRunHandoff` из IMP-208 для Git Tasks, включая unique result ref и continuation/dependency inputs;
- request-key claim response replay;
- сохранение response/event/Run/Task в одной транзакции;
- обязательный вызов Dependency Propagation service из IMP-202 при terminal `failed` после expired takeover, с recursive dependent events в той же transaction.

**Критерии:**

- 50 concurrent claims дают один active Run;
- takeover атомарно меняет current Run, fencing и lease; heartbeat/takeover race проверяется после появления heartbeat в IMP-205 и IMP-701;
- expired last attempt завершает Task `failed` и не подменяет explicit Task;
- retry claim не захватывает другую Task и возвращает исходную result ref; только новый claim transaction выделяет новый Run ID/fence/ref;
- original_only и active preference отклоняют другого agent, а после preferred_timeout другой agent может claim;
- multi-input Task без manifest получает `integration_commit_required` без подмены/автоматического merge;
- reaper не нужен для recovery.

**Spec:** CLAIM-001–011, LEASE-001/004–006, §9.3, ACC-003–005/017/018/025.

### IMP-205 — Общий Run ownership protocol, heartbeat, progress и event list

**Зависимости:** IMP-204.

**Scope:** reusable run mutation transaction helper, heartbeat/progress services, event queries.

**Реализовать:**

- единый helper для task-row lock/conditional transition;
- agent/run/current_run/fence/active validation;
- heartbeat текущего expired Run до takeover;
- progress с client event ID и optional lease renewal;
- enforcement configured event size/rate/per-Run quotas на service layer, включая replay без повторного списания quota;
- cursor-compatible event list;
- явные `lease_lost/stale_fencing_token/no_active_run` errors;
- структуру, используемую всеми последующими mutations.

**Критерии:**

- heartbeat/takeover и progress/takeover races сериализованы;
- progress после takeover не создаёт event;
- duplicate progress event ID не создаёт дубликат и не даёт bypass quotas;
- PostgreSQL-backed tests покрывают size/rate/per-Run limits;
- REST/MCP event cursor будет использовать один service.

**Spec:** LEASE-001–009, IDEM-005, MCP event parity, ACC-006/013/023.

### IMP-206 — Complete/fail/block/release и failure budget

**Зависимости:** IMP-205, IMP-203, IMP-208.

**Scope:** terminal Run commands, result model, retry/backoff, lock release.

**Реализовать:**

- complete с `self_reported/runner_attested`;
- review-none/review-required transitions;
- retryable/permanent fail, exponential backoff с jitter и `available_at`;
- block/release;
- failed_attempts/max_attempts behavior;
- locks/events/idempotency в той же транзакции;
- transaction-scoped artifact validator из IMP-106: Complete отклоняет unfinalized, чужие и other-Run references;
- `ValidateGitResult` из IMP-208 для Git Tasks: allowed profile, unique result ref, full base/head SHA и continuation linkage;
- Dependency Propagation service из IMP-202 вызывается при `complete → done`; при permanent/budget `failed` рекурсивно блокирует потомков в той же transaction;
- replay complete после `done/review` до active check.

**Критерии:**

- mutation/takeover races не позволяют старому Run изменить состояние;
- complete replay после restart не создаёт новых событий;
- последняя failure/expiry даёт `failed`;
- block/release не расходуют failure budget;
- unfinalized/чужой/other-Run artifact отклоняется в domain service до transports;
- complete/done и failure propagation проверены на прямых и транзитивных потомках;
- locks освобождаются при success/fail/block/release; cancel/recovery/takeover покрываются IMP-207/701.

**Spec:** §9.3, RESULT-001–005, IDEM-002–007, ACC-005–007/009/010/016/018/023.

### IMP-207 — Cancel, review, resolve и administrative requeue

**Зависимости:** IMP-206, IMP-202, IMP-208.

**Scope:** Task command services, dependency propagation и recovery tests.

**Реализовать:**

- transactional cancel Task/Run;
- approve и changes requested с `run_id + task_revision + head_commit` для Git results;
- immutable Review/findings и `BuildContinuation` из IMP-208 при changes requested: Task ready, original assignment preference/timeout и следующий Run через claim;
- changes requested только в `ready`;
- blocked resolve с operator decision и pending/ready result;
- admin requeue failed/cancelled/blocked, optional `additional_attempts`;
- обязательный вызов Dependency Propagation service из IMP-202 при `review approve → done` и `cancel`; service, а не отдельная transport logic, выполняет recursive failed/cancelled blocking;
- сохранение operator hold после requeue dependency до resolve;
- request-key replay и race safety.

**Критерии:**

- cancel/complete и cancel/review races сериализованы;
- старый/чужой Run или несовпадающий head SHA не может быть approved;
- changes requested сохраняет findings и continuation metadata, но не выделяет Run/fence/ref до следующего claim;
- exact replay прежнего Complete возвращает historical response без мутации, а новый key/payload для старого Run отклоняется; rework не меняет failed_attempts;
- проходит running → blocked → resolve → claim → done;
- dependency recovery проходит blocked → pending → ready;
- requeue не сбрасывает Run history или failure budget.

**Spec:** §11.4–11.5, DEP-001–005, RESULT-004/006, ACC-008/011/013/016/019/023.

### IMP-301 — Filesystem artifact storage и ownership/checksum service

**Зависимости:** IMP-205, IMP-103.

**Scope:** `internal/artifacts`, PostgreSQL metadata, filesystem storage, tests.

**Реализовать:**

- storage interface и local VPS-volume implementation;
- one-shot staged content, SHA-256 verification и transactional finalize;
- immutable references и отдельные per-request/per-artifact/per-Run/per-project limits;
- Run ownership/fencing на finalize;
- temporary-content cleanup и active-run retention;
- internal API для REST multipart и MCP base64;
- immutable Git bundle artifacts с format/base/head metadata; сервер не исполняет и не распаковывает content;
- download authorization hooks.

**Критерии:**

- checksum mismatch не создаёт visible finalized artifact;
- file I/O не держит task-row lock;
- takeover до finalize запрещает artifact attach;
- post-finalize mutation невозможна;
- каждый per-request/per-artifact/per-Run/per-project limit имеет отдельный test;
- failed uploads не оставляют неограниченный мусор.

**Spec:** ART-001–005, MCP-007, ACC-020.

---

## 9. REST transport

### IMP-401 — HTTP composition root, auth middleware и error mapping

**Зависимости:** IMP-003, IMP-103, IMP-104.

**Scope:** `cmd/taskmesh-server`, `internal/httpapi` base, app composition.

**Реализовать:**

- generated/validated OpenAPI routing;
- bearer auth и principal propagation;
- uniform domain-error mapping;
- request IDs и structured logs;
- body/timeout/rate limits;
- health/readiness wiring;
- extension points для отдельных route modules: каждый IMP-402–405 создаёт собственный `Register...Routes` файл без редактирования composition root; финальные вызовы регистрации принадлежат IMP-507;
- никаких placeholder handlers/responses для будущих endpoints.

**Критерии:**

- infrastructure smoke проверяет server startup, auth и error mapping без претензии на полный API contract; полный contract проверяется после registration в IMP-507/702;
- unauthorized/forbidden/domain errors имеют единый schema;
- server graceful shutdown и DB readiness работают;
- MCP может использовать тот же principal/domain services без HTTP handler calls.

**Spec:** CONN-002/004, SEC-001–007, §20/26.

### IMP-402 — Task REST endpoints

**Зависимости:** IMP-401, IMP-202.

**Scope:** task handlers и OpenAPI contract/integration tests.

**Реализовать:** create/list/get/update/subtasks со всеми request/revision/idempotency semantics.

**Критерии:**

- OpenAPI request/response validation;
- create/update replay и resource-conflict tests;
- running/review PATCH rejection;
- project scopes enforced.

**Spec:** §20, ACC-002/011/012/022/023.

### IMP-403 — Claim и Run REST endpoints

**Зависимости:** IMP-401, IMP-206, IMP-208.

**Scope:** claims/runs handlers и integration tests.

**Реализовать:** claim, heartbeat, progress, complete, fail, block, release и `GET /v1/runs/{id}/git-handoff` с project authorization и полным public read model из IMP-208.

**Критерии:**

- no-task `204`;
- replayed claim/complete возвращает stored responses;
- run mutation races проходят против real PostgreSQL;
- error codes соответствуют OpenAPI;
- reviewer получает remotes/refs/base/head/continuation/findings/inputs через public endpoint без SQL/internal fixtures или credentials.

**Spec:** §20, MCP-008, ACC-002–007/013/017/018/023/024.

### IMP-404 — Cancel/review/resolve/requeue/events REST endpoints

**Зависимости:** IMP-401, IMP-207.

**Scope:** task action handlers, event handler и integration tests.

**Реализовать:** все Task actions и `GET /v1/events` с auth filters/cursors.

**Критерии:**

- REST review/resolve/requeue parity;
- cancel races;
- cursor и project authorization;
- полный request-key matrix для actions.

**Spec:** §20, ACC-002/008/012/013/016/019/023.

### IMP-405 — Artifact REST endpoints

**Зависимости:** IMP-401, IMP-301.

**Scope:** multipart upload, metadata/content download, limits и tests.

**Реализовать:**

- one-shot multipart create;
- metadata и immutable content download;
- checksum/limit/ownership errors;
- request-key replay без повторного file/artifact.

**Spec:** ART-001–005, ACC-002/012/020/023.

---

## 10. MCP transport и generic client

### IMP-501 — Remote MCP server и общий principal

**Зависимости:** IMP-401, IMP-506.

**Scope:** `internal/mcpapi` base, server composition, SDK setup.

**Реализовать:**

- Streamable HTTP Remote MCP через проверенный MCP Go SDK;
- bearer auth через тот же principal service;
- tool error mapping и structured results;
- MCP instructions из IMP-506;
- SDK lifecycle/shutdown, общие request/event quotas и rate limiting, действующие на Remote MCP так же, как на REST;
- extension points с отдельными `Register...Tools` files от IMP-502–504; финальная tool registration принадлежит IMP-507;
- никакого harness detection.

**Критерии:**

- stock MCP handshake/tools list работает;
- transport connection не используется как lease heartbeat;
- unauthorized MCP request не получает domain data;
- server не содержит harness-specific branches.

**Spec:** CONN-001/003–005, MCP-001–005, SEC-004/007.

### IMP-502 — MCP task и claim tools

**Зависимости:** IMP-501, IMP-202, IMP-204.

**Scope:** tool schemas/handlers для create/list/get/update/subtask/claim.

**Реализовать:** structured outputs, request keys, workspace binding, no-claim result и domain errors.

**Критерии:**

- stock client выполняет create → claim без custom code;
- claim retry возвращает исходный Run;
- explicit managed Task даёт `managed_execution_required`;
- нет отдельной MCP state machine.

**Spec:** MCP-001–006, ACC-001/014/017/022/023.

### IMP-503 — MCP run, review, recovery и event tools

**Зависимости:** IMP-501, IMP-207, IMP-208.

**Scope:** heartbeat/progress/complete/fail/block/release/cancel/review/resolve/requeue/event_list/run_git_handoff_get.

**Реализовать:** полный run/task lifecycle, cursor parity с REST и тот же Git handoff read model, что и IMP-403.

**Критерии:**

- MCP blocked/review/dependency lifecycle совпадает с REST;
- replay после terminal state работает;
- administration scope обязателен для requeue;
- cancel/race errors корректно представлены structured output;
- MCP reviewer получает тот же Git handoff без SQL/internal service access.

**Spec:** MCP-006/008, ACC-001/002 parity/008/013/016/019/023/024.

### IMP-504 — MCP small-artifact tools

**Зависимости:** IMP-501, IMP-301.

**Scope:** `artifact_put`, `artifact_get`, base64 limits и structured errors.

**Реализовать:**

- small finalized artifact upload/download;
- checksum/request key/ownership;
- явный large-artifact error и HTTP-profile requirement.

**Критерии:**

- no silent truncation;
- large content не обходится как обещанный MCP workflow;
- replay не создаёт новый artifact;
- unauthorized download запрещён.

**Spec:** MCP-007, CONN-009, ACC-001/012/020/023.

### IMP-505 — Универсальный `taskmesh-mcp` stdio client

**Зависимости:** IMP-501.

**Scope:** `cmd/taskmesh-mcp`, generic Remote MCP client/stdio transport, packaging docs.

**Реализовать:**

- standard stdio MCP host connection;
- HTTPS Remote MCP connection и bearer credentials из environment;
- reconnect/backoff без дублирования domain calls;
- no harness launch, no workspace inspection, no harness name switches;
- diagnostics без token output.

**Критерии:**

- один binary подключается к разным stdio MCP hosts только через standard config;
- нет per-harness code;
- server/client restart recovery проверен;
- stdio client не становится обязательным для R-MCP.

**Spec:** CONN-003/008/009, ACC-001/014.

### IMP-507 — Финальная регистрация REST routes и MCP tools

**Зависимости:** IMP-402–405, IMP-502–504.

**Scope:** только composition roots, вызовы module-owned `Register...Routes/Tools`, wiring tests.

**Реализовать:**

- последовательную регистрацию всех уже реализованных route/tool modules;
- dependency injection без бизнес-логики и без изменения handlers/services;
- запуск полного server без placeholder endpoints;
- полный route/tool inventory smoke против OpenAPI/MCP contract;
- module registration tests, включая auth middleware и error mapping на каждой группе.

**Критерии:**

- все routes/tools из SPEC доступны после одной интеграции;
- отсутствующий module делает wiring test красным;
- transport workers не редактируют composition root;
- полный API smoke не использует fake success responses.

**Spec:** CONN-004/009, §20–21, ACC-001/002/014.

---

## 11. Deployment и восстановление

### IMP-601 — Docker Compose, server/admin image и Caddy

**Зависимости:** IMP-507, IMP-201.

**Scope:** Dockerfiles, Compose, Caddy, deployment configuration docs.

**Реализовать:**

- reproducible Go build; API image содержит `taskmesh-server` и `taskmesh-admin`, включая доступный внутри container bootstrap command;
- non-root runtime;
- PostgreSQL и artifact persistent volumes;
- no public PostgreSQL port;
- TLS через Caddy;
- health/readiness и controlled migration step;
- secrets только через approved environment/secret mechanism;
- NTP preflight/documented host requirement;
- lightweight operational report для disk usage, active Runs и expired leases без обязательной external metrics system.

**Критерии:**

- clean local deployment проходит health/ready и `taskmesh-admin bootstrap` выполняется внутри API container;
- operational report показывает disk/active/expired indicators и NTP check задокументирован;
- restart сохраняет Tasks/Runs/idempotency/artifacts;
- image не содержит secrets;
- production VPS rollout отдельно запрашивается и не выполняется как side effect задачи.

**Spec:** §27, ACC-013/021.

### IMP-602 — Backup/restore PostgreSQL и artifact volume

**Зависимости:** IMP-601, IMP-301.

**Scope:** `scripts/`, `docs/BACKUP.md`, restore-test automation.

**Реализовать:**

- consistent DB/artifact backup procedure и documented daily schedule через host timer/cron без отдельного scheduler service;
- retention без удаления active/review artifacts;
- clean-environment restore;
- DB-reference/content existence/SHA-256 checks;
- documented failure и partial-restore behavior.

**Критерии:**

- restore drill поднимает clean instance;
- Tasks/Runs/fences/locks/idempotency сохраняются;
- artifact content samples совпадают по SHA-256;
- backup не содержит raw bearer tokens, кроме невозможных к восстановлению hashes.

**Spec:** ART-005, §27, ACC-015.

---

## 12. Acceptance и release gates

### IMP-701 — PostgreSQL concurrency и request-key acceptance suite

**Зависимости:** IMP-105, IMP-201–207, IMP-301.

**Scope:** `tests/concurrency`, real PostgreSQL race scenarios.

**Реализовать:**

- 50-way claim одной Task и отдельный N Tasks/M clients test с фактически параллельным захватом разных Tasks;
- takeover против heartbeat, progress, complete, fail, block, release и artifact finalize;
- cancel/complete, cancel/review и cancel/resolve/requeue races;
- replay старого claim после takeover с последующим обязательным отказом старого heartbeat/mutation;
- после changes requested exact Complete replay возвращает historical response без мутации, новый key/payload отклоняется, failure budget не меняется; повторный цикл предпочитает agent последнего reviewed Run;
- workspace/resource races и release outcomes;
- attempt budget и explicit-claim no-substitution;
- dependency propagation после complete/done, review approve, permanent failure, last-attempt expiry и cancel, включая транзитивных потомков;
- Complete rejection для unfinalized/чужого/other-Run artifact;
- request-key matrix для всех команд;
- same key/body на разных resource IDs;
- restart persistence для records.

**Критерии:** ACC-003–011, ACC-013, ACC-017–018, ACC-023 проходят без skip.

### IMP-702 — REST/OpenAPI end-to-end acceptance

**Зависимости:** IMP-507, IMP-701.

**Scope:** black-box HTTP suite.

**Реализовать:** full HTTP lifecycle, OpenAPI validation, auth, events, review/recovery, artifacts и managed diagnostics. Отдельный `HTTP` profile test использует shell + stock HTTP client без MCP и без custom integration code; claim выполняется с request key и повторяется после потерянного response.

**Критерии:** ACC-001 `HTTP`, ACC-002–023 в REST-applicable части проходят; любой non-applicable пункт явно ссылается на MCP/deployment test, а не помечается молча skipped.

### IMP-703 — Remote MCP stock-client compatibility

**Зависимости:** IMP-502–504, IMP-601.

**Scope:** isolated test environments и compatibility report.

**Реализовать:**

- OpenCode `v2.4.3` через URL + bearer header;
- Qwen Code `0.24.6` через URL + bearer header;
- create → idempotent claim с повтором того же request key → progress → event_list → small artifact → complete;
- отдельный lost-claim-response test после takeover: replay возвращает исходный Run, а старый heartbeat/mutation отклоняется;
- required review/resolve lifecycle;
- без local TaskMesh component и harness plugin;
- release report с фактическими versions/configuration без secrets.

**Критерии:** ACC-001 R-MCP, ACC-012/014/016/019/020/023 в применимой части.

### IMP-704 — Stdio MCP stock-client compatibility

**Зависимости:** IMP-505, IMP-502–504, IMP-601.

**Scope:** Qwen Code `0.24.6` stdio host test и compatibility report.

**Реализовать:**

- только generic `taskmesh-mcp` command + credentials;
- полный lifecycle как в IMP-703;
- повторный launch/reconnect;
- отсутствие Qwen-specific code в server/client;
- отдельный smoke, доказывающий, что R-MCP не требует этот binary.

**Критерии:** ACC-001 S-MCP и ACC-014.

### IMP-705 — Clean bootstrap и restore acceptance

**Зависимости:** IMP-201, IMP-602, IMP-702, IMP-703, IMP-704.

**Scope:** clean deployment test.

**Реализовать:**

- bootstrap project/agent/scopes/capabilities без SQL/agentctl внутри API container;
- повтор полного ACC-001 profile suites (`R-MCP`, `S-MCP`, `HTTP`) против чистого deployment сразу после bootstrap; используются те же tests, а не сокращённый smoke;
- restart без duplicate ownership;
- backup/restore с artifact content;
- token rotation/revocation.

**Критерии:** ACC-001 для всех профилей на clean bootstrap, ACC-013/015/021, SEC acceptance.

### IMP-707 — Multi-host Git handoff и rework acceptance

**Зависимости:** IMP-601, IMP-208, IMP-301, IMP-702–704.

**Scope:** `tests/git-handoff`, isolated test-repository fixtures, compatibility evidence; дефекты продукта возвращаются владельцам соответствующих IMP-задач, а не исправляются скрытно в acceptance task.

**Реализовать:**

- GitHub и SourceCraft test remotes настраиваются через публичный `taskmesh-admin`; handoff получается только через REST/MCP public read model, без SQL/internal service fixtures;
- отдельные least-privilege credentials для simulated remote worker и локального reviewer не передаются другой стороне;
- remote worker push unique result ref → TaskMesh Complete → reviewer fetch своими read credentials → SHA/base ancestry/worktree checks;
- changes requested с findings → доработка исходным worker → новый Run/result ref → approve нового SHA;
- exact replay старого Complete возвращает historical response без мутации, а новый key/payload для старого Run отклоняется;
- preference timeout с другим worker после исчезновения исходного, `original_only` rejection и двухцикловый сценарий A → B → повторный changes requested, где preference/continuation указывают на B;
- один dependency input через stacking; mixed Git/non-Git dependencies и multi-input rejection до registered self-reported integration manifest от внешнего integrator с последующей reviewer/CI проверкой ancestors/checks;
- self-contained Git bundle без push access с server-issued result ref и finalized same-Run artifact: SHA-256, fetch в чистый reviewer repository без source remote, base/head ancestry, large bundle через HTTP и patch-only rejection;
- negative cases: arbitrary remote, duplicate ref, SHA mismatch, missing ancestry и uncommitted-only result;
- ref mutation до approve обрабатывается через changes requested/новый Run; после approve integrator блокирует mismatch, а operator создаёт новую связанную Task без requeue done;
- result refs и bundle artifacts сохраняются до окончания review/integration/retention.

**Критерии:**

- ACC-024–028 полностью зелёные на обоих Git hosts без skip;
- нет прямого подключения reviewer к machine worker или передачи его credentials;
- test refs ограничены выделенными test repositories, production/main не затрагиваются;
- report содержит exact versions и evidence без tokens/SSH keys.

**Spec:** §26, ACC-024–028.

### IMP-706 — Финальная трассировка ACC и MVP release gate

**Зависимости:** IMP-701–705, IMP-707.

**Scope:** `docs/ACCEPTANCE.md`, test evidence index, release checklist.

**Реализовать:**

- таблицу всех ACC-001–028 → автоматический/ручной test и evidence;
- подтверждение отсутствия hidden harness-specific dependencies;
- полный `go test`, race, real PostgreSQL, REST/MCP compatibility, multi-host Git handoff/rework и restore;
- список сознательно отложенных post-MVP features;
- известные limitations без незадекларированных skip.

**Критерии:**

- все 28 ACC имеют зелёное evidence;
- release не считается готовым при отсутствующем compatibility или restore test;
- production deploy и remote publishing не выполняются автоматически.

---

## 13. Traceability matrix

| Spec acceptance | Основные задачи |
|---|---|
| ACC-001 | IMP-501–505, IMP-507, IMP-702–705 |
| ACC-002 | IMP-003, IMP-401–405, IMP-507, IMP-702 |
| ACC-003–006 | IMP-204–207, IMP-301, IMP-701 |
| ACC-007 | IMP-105, IMP-204–206, IMP-701/702 |
| ACC-008 | IMP-202, IMP-204, IMP-206, IMP-207, IMP-701/702 |
| ACC-009–010 | IMP-203, IMP-204–207, IMP-701 |
| ACC-011 | IMP-106, IMP-202, IMP-207, IMP-701/702 |
| ACC-012 | IMP-104, IMP-401/501, IMP-702–704 |
| ACC-013 | IMP-205–207, IMP-601, IMP-701/702/705 |
| ACC-014 | IMP-003/506, IMP-501–505, IMP-702–704 |
| ACC-015 | IMP-301, IMP-602, IMP-705 |
| ACC-016 | IMP-206/207, IMP-404/503, IMP-701–703 |
| ACC-017 | IMP-105/204, IMP-403/502, IMP-701–704 |
| ACC-018 | IMP-204/206/207, IMP-701/702 |
| ACC-019 | IMP-207, IMP-404/503, IMP-702/703 |
| ACC-020 | IMP-106, IMP-206, IMP-301, IMP-405/504, IMP-701–704 |
| ACC-021 | IMP-104/201/601, IMP-702–705 |
| ACC-022 | IMP-202, IMP-402/502, IMP-702/703 |
| ACC-023 | IMP-105 и все command tasks, IMP-701–704 |
| ACC-024 | IMP-104/106/201/208/403/503, IMP-707 |
| ACC-025 | IMP-106/204/206/207/208, IMP-701/702, IMP-707 |
| ACC-026 | IMP-202/204/208, IMP-701/702, IMP-707 |
| ACC-027 | IMP-208/301/405/504, IMP-707 |
| ACC-028 | IMP-104/106/202/206/207/208, IMP-701/702, IMP-707 |

## 14. Integration gates

### Gate A — Foundation

После IMP-001–003:

- module/build/test commands работают;
- OpenAPI complete и валиден;
- больше нет запланированных parallel edits contract.

### Gate B — Persistence

После IMP-101–106:

- clean migration проходит;
- test harness стабилен при parallel packages;
- auth/task/idempotency repositories покрыты real PostgreSQL tests.

### Gate C — Core correctness

После IMP-204–207:

- все core concurrency tests зелёные;
- нельзя обойти fencing, workspace locks, failure budget или blocked/review rules;
- transports ещё не считаются доказательством domain correctness.

### Gate D — Transports

После IMP-401–505 и финальной регистрации IMP-507:

- REST/OpenAPI contract и MCP tools используют один service layer;
- полный route/tool inventory smoke зелёный без placeholders;
- нет harness-specific logic;
- stdio client необязателен для R-MCP.

### Gate E — Release candidate

После IMP-701–707:

- все ACC-001–028 покрыты evidence;
- backup/restore выполнен фактически;
- compatibility report содержит exact client versions;
- working tree чистый, все задачи влиты, независимый review пройден.

## 15. Правила изменения плана

- Новая функциональность сначала попадает в SPEC или явно в post-MVP.
- Изменение зависимостей фиксируется в этом документе.
- Атомарную задачу нельзя расширять «попутными» исправлениями.
- Если worker обнаружил пробел спецификации, он останавливается и возвращает вопрос оркестратору, а не выбирает semantics самостоятельно.
- Если две задачи начали требовать одни migration/OpenAPI/generated files, они последовательно интегрируются через владельца поверхности.
- План не является разрешением начинать кодинг, deploy или push без отдельной команды пользователя.

## 16. Findings delivery (пост-MVP расширение)

Основание: [FINDINGS_DELIVERY_SPEC.md](FINDINGS_DELIVERY_SPEC.md) (проект после команды architect/writer/tester, решения координатора — §2). Черновики и сценарии: `docs/review-findings-drafts/01-architecture.md`, `02-spec-text.md`, `03-tests.md`. Реализация по §9 спецификации: сначала нормативная синхронизация (IMP-801–803), затем код (IMP-804–808), затем acceptance (IMP-809) и уборка workaround (IMP-810). Правила §1–§4 и §15 действуют полностью; каждая задача — отдельный worktree `imp-<id>-<short-name>`, отдельный коммит, worker не пушит и не мержит.

**Статус:** IMP-801–810 выполнены в общем рабочем дереве под координацией владельца сессии (гейты fmt-check/vet/test/race/integration зелёные по IMP-809, дефекты авторизации исправлены до gate). Коммиты по задачам, пуш и закрытие TaskMesh-карточек IMP-801…810 не выполнены и требуют отдельного решения владельца; TaskMesh-карточки остаются записями декомпозиции (IMP-801–803 `ready`, остальные `pending` по зависимостям) и прогонами через claim не закрывались.

### Волны

| Волна | Задачи | Параллельность |
|---|---|---|
| F-A | IMP-801, IMP-802, IMP-803 | Параллельно, разные файлы; решения §2 спецификации фиксированы до старта |
| F-B | IMP-804, IMP-805, IMP-807 | Параллельно после Gate F-A, разные поверхности |
| F-B2 | IMP-806, IMP-808 | После IMP-804/IMP-805 соответственно |
| F-C | IMP-809 → IMP-810 | Последовательно |

### IMP-801 — Синхронизация SPEC: требования FIND-001–013

**Зависимости:** нет.

**Scope:** только `docs/SPEC.md`.

**Реализовать:** FIND-001…013 (текст — `02-spec-text.md` §2 с поправками FINDINGS_DELIVERY_SPEC §2–§3) в §18/§21/§23/§25/§26.2; правки REWORK-002/REWORK-003; ACC-030…034 в §30. Числовая `Task.revision` не меняется state-переходами как содержательный инвариант (FIND-002).

**Критерии:** каждый FIND встречается один раз в нормативном тексте; ссылки REWORK/MCP-008 на FIND согласованы; нет противоречий с §26.2/REWORK-001…005.

**Spec:** FINDINGS_DELIVERY_SPEC §3–§4, §9.

### IMP-802 — Синхронизация DECISIONS и AGENT_PROTOCOL

**Зависимости:** нет.

**Scope:** только `docs/DECISIONS.md`, `docs/AGENT_PROTOCOL.md`.

**Реализовать:** новая D-запись о read-модели findings (канонический Review, запрет записи в instructions, отклонённые альтернативы); в AGENT_PROTOCOL — чтение findings воркером (`task_get`, continuation claim, `event_list`), handoff без Git возвращает 200 `git_available:false`.

**Критерии:** терминология и имена полей совпадают с IMP-801; D-запись не противоречит D15/D18/D19.

**Spec:** FINDINGS_DELIVERY_SPEC §2, §5, §9.

### IMP-803 — Синхронизация OpenAPI

**Зависимости:** нет.

**Scope:** только `api/openapi.yaml`.

**Реализовать:** схемы `ReviewView`/`FindingView`; `reviews`/`last_review` в task read; `continuation` в claim response; `phase`/`summary`/`findings` в событии `task.reviewed`; nullable Git-поля и `git_available` в handoff read model; `finding.id` optional в review request (REST и MCP-описание).

**Критерии:** OpenAPI валиден; поля 1-в-1 с §4 спецификации; generated bindings не требуются этой задачей.

**Spec:** FINDINGS_DELIVERY_SPEC §3–§4.

### Gate F-A — Нормативная синхронизация

После IMP-801–803: координатор сводит имена полей и нумерацию FIND по трём файлам; расхождения правятся владельцами файлов до старта F-B.

### IMP-804 — Handoff DTO и envelope без Git (FIND-006, FIND-007)

**Зависимости:** IMP-801, IMP-802, IMP-803.

**Scope:** `internal/service/githandoff/continuation.go`, `internal/service/githandoff/service.go`; при необходимости DTO в этом же пакете.

**Реализовать:** top-level `findings` с JSON-тегом в нижнем регистре; `git_available`; `profile`/`handoff` nullable; `HandoffForRun` без Git handoff возвращает envelope (200 на транспорте) вместо `git_result_required`; вложенный `review` сохраняется.

**Критерии:** unit/service тесты: Git run как раньше + credentials отсутствуют; non-Git run с review отдаёт findings; non-Git без review отдаёт `findings: []`, `review_id: null`.

**Spec:** FIND-006, FIND-007; MCP-008.

### IMP-805 — Проекция reviews в `task_get` (FIND-003)

**Зависимости:** IMP-801, IMP-802, IMP-803.

**Scope:** `internal/service/tasks/service.go` (read), `internal/httpapi/handlers.go` (GET task), `internal/mcpserver/server.go` (`task_get`) — владелец task_get envelope на обоих транспортах.

**Реализовать:** `reviews[]` newest-first (`created_at DESC, id DESC`) и `last_review` из `reviewstore.ByTask*`; авторизация существующая (`tasks:read` + project).

**Критерии:** REST/MCP паритет на одной БД; задача без review: `reviews: []`, `last_review: null`; `approved` последним: findings пустые.

**Spec:** FIND-003, FIND-008, FIND-009.

### IMP-806 — Continuation-блок в claim (FIND-004, FIND-012)

**Зависимости:** IMP-804, IMP-801, IMP-802, IMP-803.

**Scope:** `internal/service/claim/service.go`; подключение `BuildContinuation` из githandoff (без изменения его DTO из IMP-804).

**Реализовать:** `claim.Result.continuation {review_id, continuation_of, task_revision, head_commit, summary, findings}` в той же транзакции, что аллокация Run; replay по request key возвращает сохранённый блок.

**Критерии:** integration: changes_requested → явный и generic claim получают findings без handoff; обычный claim без continuation; конкурентный claim — один Run.

**Spec:** FIND-004, FIND-008, FIND-012; REWORK-002.

### IMP-807 — События `task.reviewed` с findings и фазой (FIND-005)

**Зависимости:** IMP-801, IMP-802, IMP-803.

**Scope:** `internal/service/commands/service.go` (review event), `internal/service/runs/terminal.go` (submitted event).

**Реализовать:** фактический review: `phase: "decision"` + `summary`, `findings`, `task_id`, `task_revision`, `head_commit`; complete-before-review: `phase: "submitted"`, `review_id: null`, `findings: []`. Тип события не меняется.

**Критерии:** REST/MCP `event_list` отдают одинаковый payload; старые события без фаз читаются.

**Spec:** FIND-005, FIND-008.

### IMP-808 — Паритет `finding.id` в MCP (FIND-013)

**Зависимости:** IMP-805, IMP-801, IMP-802, IMP-803.

**Scope:** `internal/mcpserver/server.go` (`task_review`).

**Реализовать:** принимать клиентский `finding.id` как REST; отсутствующий — генерировать; уникальность внутри Review валидируется общим путём.

**Критерии:** MCP review с явными id сохраняет их в `last_review` и continuation; повтор по request key не даёт `idempotency_conflict`.

**Spec:** FIND-013, FIND-008, FIND-012.

### IMP-809 — Acceptance и contract тесты findings delivery

**Зависимости:** IMP-804, IMP-805, IMP-806, IMP-807, IMP-808.

**Scope:** `tests/acceptance/`, `tests/contract/`, сервисные тесты затронутых пакетов.

**Реализовать:** сценарии S-FND-01…18 и N-FND-01…14 из `03-tests.md` с поправками FINDINGS_DELIVERY_SPEC §2/§6 (handoff без Git = 200; ревизия = содержание, не число).

**Критерии:** все гейты §4 зелёные на реальном PostgreSQL, включая `make race`; REST/MCP паритет покрыт; ACC-030…034 имеют evidence.

**Spec:** FIND-001…013, ACC-030…034, ACC-019.

### IMP-810 — Уборка workaround и трассировка

**Зависимости:** IMP-809.

**Scope:** `docs/ACC_TRACEABILITY.md`; операционная правка задачи advance-base (`9bab9539…`) revisioned PATCH без append findings.

**Реализовать:** убрать из `instructions` задачи advance-base блок «Ревью прогона…» отдельной ревизией; отметить FIND/ACC evidence в трассировке; статус задач §16.

**Критерии:** instructions задачи не содержат findings-текста; трассировка ссылается на коммиты IMP-801–809.

### Gate F-B/C — Findings delivery

После IMP-801–810: воркер на чистом universal MCP-клиенте проходит цикл `review → changes_requested → claim continuation с findings → approve` для задачи без Git-профиля и с Git-профилем; все гейты §4 зелёные; review координатора пройден.

**Статус §16:** выполнено и смержено (PR #17 — IMP-801–810 база findings delivery; PR #18 — content_revision split, лимит reviews, resolved_finding_ids). Деплой на стенд hermes-orenda выполнен дважды (dc4517e, затем c1119fc с миграциями 00005–00007), live-check 25/25. TaskMesh-карточки IMP-801…810 закрыты координатором как выполненные в составе PR #17/#18.

## 17. Backlog: последующие этапы SPEC §31 и отложенные решения

Задачи этого раздела — эпики, а не готовые к claim карточки: каждая требует отдельной спецификации (SPEC или OBS-документ), разложения на атомарные IMP-задачи по правилам §1–§2 и явного разрешения владельца. В TaskMesh карточки не заводятся до такой спецификации, чтобы свободный агент не взял неописанную работу.

| Эпик | Статус на 2026-12-25 | Следующий шаг |
|---|---|---|
| Generic `agentctl` (OpenAPI-клиент) | Не реализован: универсальный `taskmesh-mcp` закрывает MCP-профиль, CLI-клиента нет | Спецификация командного скелета поверх OpenAPI |
| Managed runner / reference headless execution | Реализован вне baseline: `cmd/taskmesh-runner` с systemd-юнитами на code-factory | Поддержание; reference headless = runner |
| Local agent-node (node/workspace binding) | Не реализован | Спецификация binding и workspace-протокола |
| Дополнительные MCP authorization flows | Bearer-профиль работает (remote MCP, stdio client); OAuth-подобных flows нет | Спецификация flows перед реализацией |
| S3 artifacts backend | Файловый backend; S3 не подключён | Спецификация storage-интерфейса: filesystem → S3 с checksum/migration |
| Metrics, quotas, scheduling improvements | Частично: rate-limit есть, observer metrics есть | Приоритизация метрик и квот по наблюдаемой нагрузке стенда |
| Side-effect executor с fencing-aware authorization | Не реализован (в MVP сознательно исключён) | Отдельная спецификация безопасности до любого кода |
| Merge queue для coding workflows | Не реализован как продукт; слияния идут через GitHub PR вручную | Спецификация очереди и её связи с review-гейтами |
| Observer + OpenCode интеграция | Ядро observer реализовано и влито (OBS-IMP-001…009); observer-служба на стенде hermes-orenda отсутствует | Решение владельца о деплое observer и OpenCode-интеграции |
| `task_comments` | Реализовано: SPEC §9.4 CMT-001..CMT-006, миграция `00008`, REST+MCP (scope `tasks:comment`, immutable, metadata-only `task.commented`) | Observer-уведомления о комментариях — только отдельным решением |
