# Proposal: generic `agentctl`

Статус: проектирование, не нормативное изменение протокола и не план автоматического
включения в baseline. Документ предлагает generic CLI в рамках SPEC §31.1. Он
использует существующий REST/OpenAPI contract (`api/openapi.yaml`) и не добавляет
новый transport или новый domain service.

## 1. Назначение и границы

`agentctl` — человеческий и агентный CLI для lifecycle задач поверх REST API
TaskMesh. Он удобен для интерактивного запуска, shell-скриптов и headless-агента,
который умеет выполнять HTTP-запросы, но не умеет MCP. CLI не знает ничего о
конкретном harness, IDE, runner или workspace implementation. Он только передаёт
стандартные поля REST contract и показывает server response.

Профили подключения и границы:

| Инструмент | Transport | Для чего предназначен | Чего не делает |
|---|---|---|---|
| `agentctl` | REST/OpenAPI `https://host/v1/...` | Lifecycle задачи: create, claim, run mutations, review и чтение | Не запускает harness, не управляет процессом, не подключается к PostgreSQL, не содержит adapter/plugin |
| `taskmesh-mcp` | stdio client к Remote MCP | Дать MCP-compatible harness универсальный stdio вход | Не является CLI, не запускает harness и не содержит harness-specific logic |
| `taskmesh-admin` | PostgreSQL/operator CLI | Bootstrap проектов и агентов, grants/credentials, migration и privileged maintenance | Не должен становиться клиентом для обычного agent lifecycle через REST |

`agentctl` не дублирует operator-функции `taskmesh-admin`: в нём нет `bootstrap`,
`project`, `agent`, `rotate`, `revoke`, `grants`, `migrate`, `maintenance`, прямого
DSN/SQL и административного `requeue`. Команды `cancel`, `review` и `events` в
`agentctl` являются обычными REST lifecycle/read действиями с scope-проверкой
сервера; наличие одноимённых удобств в admin не меняет их transport или
authorization model.

Главный инвариант: REST, Remote MCP и stdio MCP используют один service layer и
одну модель состояния. Добавление или использование `agentctl` не требует
harness-specific адаптера. Результат universal client остаётся `self_reported`,
если его нельзя независимо проверить.

## 2. Предлагаемый CLI

Синтаксис MVP:

```text
agentctl [global flags] tasks <command> [command flags]
agentctl [global flags] artifacts <command> [command flags]
```

`--json` является global flag и должен работать перед или после подкоманды.
Идентификаторы задач и прогонов принимаются позиционным аргументом, а все
поля, которые могут содержать пробелы или JSON, передаются flags/files.

| Команда | REST operation | Основные flags и wire semantics | Scope/замечания |
|---|---|---|---|
| `tasks list` | `GET /v1/tasks` | `--status` (повторяемый или comma-separated), `--parent-task-id`, `--only-subtasks`, `--limit`, `--cursor` | Печатает `TaskList`, включая `next_cursor` |
| `tasks get TASK_ID` | `GET /v1/tasks/{id}` | `--reviews-limit` (1..500) | Печатает `TaskDetail`, включая `reviews` и `last_review` |
| `tasks create` | `POST /v1/tasks` | `--title` (обязателен), `--instructions`, повторяемый `--acceptance-criterion`, `--depends-on`, `--priority`, `--required-capability`, `--execution-policy`, `--review-policy`, `--workspace-mode`, `--exclusive-resource`, `--max-attempts`, `--lease-seconds`, `--available-at`, `--context-file`, `--git-profile-id`, `--base-commit`, `--assignment-policy`, `--preferred-agent-id`, `--preferred-until` | `--request-key`; scope `tasks:create`; `context-file` содержит JSON object и не должен содержать secrets |
| `tasks claim` | `POST /v1/claims` | optional `--task-id`, `--host-id` + `--workspace-id` (вместе), `--client-instance-id`, повторяемые `--required-capability` и `--execution-policy` | `--request-key` обязателен логически и генерируется автоматически; `204` означает нормальный `claimed=false`, а не failure; результат содержит Task, Run, fencing token, lease и continuation |
| `tasks heartbeat RUN_ID` | `POST /v1/runs/{id}/heartbeat` | `--fencing-token` обязателен, `--lease-seconds` | `--request-key`; повторять с тем же ключом и тем же payload |
| `tasks progress RUN_ID` | `POST /v1/runs/{id}/events` | `--fencing-token`, `--client-event-id` обязательны, `--message`, `--data-file`, `--renew-lease`, `--lease-seconds` | Endpoint использует `client_event_id` как idempotency key события и в текущем API не принимает `X-Request-Key`; CLI не маскирует эту разницу и не обещает request-key semantics для progress |
| `tasks complete RUN_ID` | `POST /v1/runs/{id}/complete` | `--fencing-token`, `--outcome`, `--summary`, optional `--result-file` с объектом `result` (checks/artifacts/git) | `--request-key`; convenience flags объединяются с JSON result, конфликтующие значения отклоняются локально |
| `tasks fail RUN_ID` | `POST /v1/runs/{id}/fail` | `--fencing-token`, `--error-code`, `--message`, `--retryable`; optional `--salvaged-file` | `--request-key`; `salvaged` передаётся только явно |
| `tasks block RUN_ID` | `POST /v1/runs/{id}/block` | `--fencing-token`, `--reason` | `--request-key`; просит intervention, не является operator requeue |
| `tasks release RUN_ID` | `POST /v1/runs/{id}/release` | `--fencing-token`, `--reason` | `--request-key`; возвращает задачу в очередь без расхода attempt budget по протоколу |
| `tasks cancel TASK_ID` | `POST /v1/tasks/{id}/cancel` | `--reason` | `--request-key`; действует только в рамках разрешений identity |
| `tasks review TASK_ID` | `POST /v1/tasks/{id}/review` | `--run-id`, `--task-revision`, `--decision` (`approved`/`changes_requested`), `--summary`, `--findings-file`, `--resolved-finding-id` | `--request-key`; findings JSON соответствует `ReviewFinding[]`; обычно требует `review` scope |
| `tasks events` | `GET /v1/events` | `--after`, `--task-id`, `--run-id`, `--limit`; `--follow` не входит в core MVP | Инкрементальное чтение через `next_cursor`; в `task.reviewed` сохранять phase/findings без пересчёта |
| `artifacts put RUN_ID` | `POST /v1/runs/{id}/artifacts` | `--file` обязателен, `--name`, `--media-type`, `--sha256` (по умолчанию вычислить), `--fencing-token` | MVP+ по времени; multipart upload, обязательный `X-Request-Key`, повтор с тем же ключом и payload возвращает тот же artifact |
| `artifacts get ARTIFACT_ID` | `GET /v1/artifacts/{id}` | нет | MVP+ по времени; metadata JSON |
| `artifacts download ARTIFACT_ID` | `GET /v1/artifacts/{id}/content` | `--output FILE` (по умолчанию stdout только в non-tty) | MVP+ по времени; проверять `X-Artifact-SHA256` и content length, если они присутствуют |

Команды, не вошедшие в MVP, но существующие в REST/MCP contract (`tasks update`,
`subtasks`, `resolve`, `requeue`, Git handoff как отдельная команда), не должны
появляться случайно как неполные aliases. Их можно добавить отдельными proposal или
после подтверждения coordinator.

### Флаги и чтение structured input

- Повторяемые list flags принимают несколько значений и comma-separated форму;
  итоговый список дедуплицируется только там, где это допускает API.
- `--context-file`, `--data-file`, `--result-file`, `--findings-file` и
  `--salvaged-file` читают JSON из файла. Значение `-` может означать stdin,
  если это согласовано как отдельное решение; в core MVP лучше поддержать только
  regular file, чтобы не смешивать body и terminal output.
- `--result-file` содержит именно объект `result`, а не полный REST envelope.
  CLI валидирует JSON object, но не пересчитывает domain semantics.
- `--json` печатает server JSON без human table rendering. Для `204` claim выводится
  `{"claimed":false}`.
- Без `--json` допустимы короткие human summaries, но ошибки и результаты должны
  оставаться пригодными для shell: status и идентификаторы не теряются.

## 3. Authentication и endpoint

Global flags:

```text
--url URL          REST origin, например https://taskmesh.example.com
--token-file PATH  путь к файлу с bearer token; сам token никогда не находится в argv
--timeout DURATION default 30s
--json             machine-readable output
--version
```

Рекомендуемые переменные окружения:

```text
TASKMESH_AGENTCTL_URL
TASKMESH_AGENTCTL_TOKEN
TASKMESH_AGENTCTL_TOKEN_FILE
```

`--url` имеет приоритет над `TASKMESH_AGENTCTL_URL`; URL без `/v1` считается
origin, trailing slash удаляется, а CLI добавляет `/v1` к REST paths. URL MCP
(`/mcp`) для `agentctl` невалиден. Token загружается либо из
`TASKMESH_AGENTCTL_TOKEN`, либо из `--token-file`/`TASKMESH_AGENTCTL_TOKEN_FILE`.
Если одновременно заданы token value и token file, лучше завершать локальной
ошибкой конфигурации, а не молча выбирать credential. Файл читается целиком,
обрезаются только внешние пробелы и перевод строки; пустой token отвергается.

`--token` запрещён. Secret нельзя передавать через argv, URL, JSON body, task,
event, artifact name, stdout или диагностические логи. В HTTP запросах используется
только:

```http
Authorization: Bearer <token>
```

Значение `Authorization` никогда не логируется. Не следует автоматически читать
`.env`: deployment должен передать environment или token file штатным способом.
TLS и certificate verification остаются настройкой стандартного `net/http`; MVP
не добавляет insecure bypass и не следует redirect на другой host с bearer token.

## 4. Request keys и at-least-once

Для каждой изменяющей команды, где REST endpoint поддерживает request key, CLI
формирует `X-Request-Key`. Явный `--request-key VALUE` имеет приоритет. Если flag
не задан, CLI генерирует cryptographically random key (UUID-подобная строка) один
раз на invocation и использует его для всех transport retries этой операции.
Генератор реализуется через `crypto/rand`, без SDK.

Ключ не является secret. При transport error в human diagnostics и в
`--json` structured error нужно показать `request_key`, чтобы пользователь мог
повторить команду с тем же `--request-key`. Успешный domain JSON не следует
загрязнять дополнительным полем, которого нет в OpenAPI. Автоматический retry по
умолчанию лучше не включать; если coordinator утвердит `--retries N`, все повторы
idempotent request обязаны использовать тот же ключ. Повтор shell-команды без
явного ключа всегда считается новой логической операцией.

`tasks progress` — специальный случай: его REST schema использует обязательный
`client_event_id`, а handler не принимает request key. CLI требует этот ID и не
подменяет его `--request-key`; повтор progress с тем же `client_event_id` должен
проверяться server-side. Для artifact upload request key обязателен, передаётся
заголовком, а не в multipart field.

## 5. Ошибки, JSON и exit codes

REST domain error имеет стабильные `code` и `message`, optional `details` согласно
SPEC §20 и §21. CLI не переводит и не переименовывает codes. В частности, должны
сохраняться `not_found`, `forbidden`, `project_forbidden`,
`dependencies_unsatisfied`, `workspace_required`, `workspace_busy`,
`resource_busy`, `task_not_claimable`, `invalid_state`, `attempts_exhausted`,
`no_active_run`, `lease_lost`, `stale_fencing_token`, `idempotency_conflict`,
`revision_conflict`, `artifact_too_large`, `payload_too_large` и `rate_limited`.
Полный allowlist берётся из SPEC, а не копируется в код CLI как новая истина.

Для `--json` предлагается единая форма ошибки, чтобы domain и client errors можно
было разбирать одинаково:

```json
{
  "error": {
    "kind": "domain",
    "code": "lease_lost",
    "message": "...",
    "details": {"...": "..."},
    "http_status": 409
  }
}
```

`kind` принимает `domain`, `config`, `usage`, `transport`, `protocol` или
`server`. Для domain error `code` — server code без изменений. Для client error
используются стабильные CLI codes (`missing_url`, `missing_token`,
`invalid_flag`, `transport_error`, `invalid_json_response`); это не новые domain
codes. В non-JSON режиме печатается одна строка на stderr с code и message,
details не теряются в `--json`.

Предлагаемые exit codes:

| Code | Значение |
|---:|---|
| `0` | Успех, включая валидный `tasks claim` с HTTP `204`/`claimed=false` |
| `1` | Ошибка использования или локальной валидации flags/files (`usage`, `invalid_flag`) |
| `2` | Ошибка локальной конфигурации/auth setup: отсутствует URL/token, конфликт token sources |
| `3` | Transport failure: DNS, TLS, timeout, connection reset; response domain не получен |
| `4` | Непредвиденный HTTP protocol/decode response, нарушенный JSON/content type |
| `5` | Server domain rejection: HTTP 4xx с structured `Error`, включая `forbidden`, `lease_lost`, `idempotency_conflict` |
| `6` | HTTP 5xx или иной server failure без успешного domain envelope |
| `7` | Локальный artifact/file I/O failure после корректного разбора flags |

401/403 с валидным error envelope относятся к `5`, а отсутствие token до запроса —
к `2`. Код `0` для `claimed=false` важен для polling loop: отсутствие подходящей
задачи — состояние протокола, а не авария.

## 6. Структура кода

Новый entrypoint: `cmd/agentctl`. Все Go files остаются в одном пакете `main`,
как у соседних command entrypoints. В runtime dependency используются только
stdlib и существующий `internal/buildinfo`; новый внешний SDK, OpenAPI generator,
MCP SDK и отдельный client library не добавляются.

Предлагаемая структура:

```text
cmd/agentctl/
  main.go              # main, signal context, top-level exit handling
  cli.go               # subcommand/global flag parsing and local validation
  client.go            # URL normalization, http.Client, Bearer header, JSON calls
  protocol.go          # wire structs, error envelope, request-key generation
  commands.go          # task commands and endpoint-to-command mapping
  artifacts.go         # optional multipart upload and content download
  output.go            # --json/human output, exit-code classification
  main_test.go         # parser, command dispatch, exit codes
  client_test.go       # httptest transport/auth/replay/error tests
  artifacts_test.go    # multipart/checksum/download tests (if artifact slice lands)
```

`client.go` должен иметь тестируемый `RoundTripper`/`http.Client`, а не вызывать
`http.DefaultClient` непосредственно в command handlers. JSON request/response
structs локальны `cmd/agentctl`; domain/service packages не должны импортировать
CLI. HTTP helper обязан ограничивать response body, закрывать body, корректно
обрабатывать `204`, не логировать request body с token и различать transport error
от server error.

Multipart artifact upload строится на `mime/multipart`, `crypto/sha256` и
`io`; download может стримить во временный файл с последующим atomic rename.
Команды не должны содержать ветвления по harness name, MCP capability или IDE.

## 7. План реализации по файлам

1. `cmd/agentctl/main.go`, `cli.go`: добавить dispatch, usage, global flags,
   context timeout, token source validation и exit mapping. Не копировать
   operator/admin parser.
2. `protocol.go`: описать только необходимые OpenAPI wire types, `apiError`,
   UUID/request-key generator, list parsing и JSON file loading. Не добавлять
   новую бизнес-логику состояния.
3. `client.go`: реализовать authenticated REST client, paths, query encoding,
   `X-Request-Key`, response size limit, `204`, structured error decoding и
   transport/protocol distinction.
4. `commands.go`: реализовать ровно таблицу lifecycle commands; каждый handler
   строит один documented request и печатает server result. Для progress сохранить
   отдельный `client_event_id` path.
5. `artifacts.go`: при наличии времени добавить multipart put, metadata get,
   download, checksum/content-length validation и request-key replay behavior.
6. `output.go`: human/JSON render, stderr policy, exit codes; stdout в JSON mode
   должен содержать только один результат или error object.
7. `main_test.go`, `client_test.go`, `artifacts_test.go`: unit и `httptest`
   tests из следующего раздела.
8. `tests/contract/agentctl_contract_test.go` (integration build tag) либо
   эквивалентный contract test рядом с CLI: проверить, что все method/path и
   request field names CLI совпадают с `api/openapi.yaml`. Это проверка
   синхронизации, а не повод добавлять generated SDK.

## 8. Тест-план

### Unit

- parsing command/flags, повторяемые списки, required combinations
  (`--host-id` вместе с `--workspace-id`, fencing token, review decision);
- URL normalization и precedence `--url`/environment;
- token source precedence/conflict, отсутствие token в error/output/log buffers;
- request-key generation: non-empty, valid length, different invocations produce
  different keys, one command/retry reuses exactly the same key;
- progress requires `client_event_id` and does not accidentally send a request key;
- JSON files validate object/array shapes and reject malformed input;
- exit-code classification and `204 claimed=false`.

### `httptest`/mock server

- assert method, path, query encoding, Bearer header, `X-Request-Key`, JSON
  body fields and no accidental `/mcp` call;
- test every lifecycle endpoint with representative OpenAPI response and
  `--json` passthrough;
- test claim `200` and `204`, including no task as exit code 0;
- return structured 400/401/403/409 errors and assert original domain code,
  details, HTTP status and exit 5;
- return malformed JSON, unexpected content type, 5xx, timeout and connection
  failure; assert distinct exit 3/4/6;
- simulate lost response/retry and assert the same `X-Request-Key` and payload;
- progress replay uses the same `client_event_id`;
- artifact put checks multipart file/name/media type/sha256/fencing token,
  mandatory request key, replay, and download checksum if artifact slice lands;
- verify stderr never contains Authorization or token contents.

### OpenAPI contract

Contract test должен читать `api/openapi.yaml` и проверять как минимум:

- endpoint/method table для всех core commands;
- documented request property names used by CLI (`request_key`, fencing token,
  `client_event_id`, review and result fields);
- response/error schemas used by decoding (`TaskList`, `TaskDetail`, `ClaimResult`,
  `HeartbeatResult`, `TerminalResult`, `Event`, `Artifact`, `Error`);
- artifact multipart path and required `X-Request-Key` if artifact slice is
  enabled.

Тесты не должны требовать реальный PostgreSQL для CLI unit suite. Реальный REST
integration/acceptance contour может использовать существующий server testkit и
проверять полный цикл `create → claim → heartbeat → progress → complete`,
request-key replay, fencing/lease errors и cancellation. Concurrency guarantees
по-прежнему проверяются на PostgreSQL на стороне TaskMesh, а не фальшивым
in-memory lock в CLI.

## 9. Критерии приёмки

- `go build ./cmd/agentctl` и обычный `go test ./cmd/agentctl` проходят; CLI не
  добавляет external SDK и не требует MCP/server adapter.
- Все core commands из таблицы вызывают ровно documented REST operation и
  корректно передают query/body/header поля.
- Claim с отсутствием задачи завершается `0` и даёт machine-readable
  `claimed=false`.
- Каждая поддержанная mutating REST operation получает явный или автоматически
  сгенерированный request key; повтор с тем же ключом не создаёт вторую domain
  mutation. Progress использует `client_event_id` согласно отдельному contract.
- Token никогда не принимается через `--token`, не печатается и не попадает в
  URL, body или logs; auth работает из env или token file, URL — через flag/env.
- `--json` стабильно выдаёт JSON result/error; server domain error code/details
  сохраняются; exit codes различают usage/config/transport/protocol/domain/server.
- `tasks review`, `cancel`, `release` не обходят server authorization и не
  получают privileged behavior `taskmesh-admin`.
- Ни один кодовый путь не зависит от названия harness, MCP session или локального
  workspace implementation.
- Если artifact slice включён, он использует mandatory request key, multipart
  REST contract, checksum и безопасный download; если не включён, lifecycle MVP
  не блокируется и команда явно документируется как отложенная.

## 10. Открытые вопросы координатору

1. Утвердить имена credential variables: предлагается
   `TASKMESH_AGENTCTL_URL`, `TASKMESH_AGENTCTL_TOKEN` и
   `TASKMESH_AGENTCTL_TOKEN_FILE`; нужен ли fallback на `TASKMESH_MCP_URL` для URL
   без `/mcp` или это создаст опасную неоднозначность?
2. Утвердить синтаксис: оставить единый namespace `agentctl tasks ...` или
   сделать lifecycle команды корневыми (`agentctl claim`, `agentctl complete`)?
3. Нужен ли `--retries N` в MVP? Рекомендация: нет скрытых retries по умолчанию;
   если нужен flag, все retries должны использовать тот же request key.
4. Включать ли `artifacts put/get/download` в обязательный MVP или оставить
   optional slice после core lifecycle? Рекомендация: включить metadata/download,
   а multipart upload добавить только при готовом server contract test.
5. Утвердить exact exit-code numbers, особенно различие HTTP 401/403 от остальных
   domain errors и policy для HTTP 429 `rate_limited`.
6. Должен ли `--result-file` быть единственным способом передать сложный result,
   или coordinator хочет полный набор convenience flags для checks/git/artifact
   refs в первой версии?
7. Нужен ли `tasks events --follow` в первом релизе? Рекомендация: сначала cursor
   polling без долгоживущего соединения.
8. Разрешить ли stdin (`--data-file -`, `--result-file -`) и как гарантировать,
   что JSON output не смешивается с input/error streams?
