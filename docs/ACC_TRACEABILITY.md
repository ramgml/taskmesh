# Трассировка acceptance criteria

Документ связывает требования `docs/SPEC.md` §30 с реализацией и тестами
TaskMesh. Статусы:

- **автоматизировано** — критерий проверяется тестом на реальном PostgreSQL;
- **частично** — серверная часть проверяется автоматически, внешняя сторона
  (реальный Git host, stock-клиент, restore на боевом контуре) требует
  окружения;
- **внешний контур** — критерий проверяется только вручную или в отдельном
  окружении с реальными Git hosts и реальными harness.

| ACC | Реализация | Проверка | Статус |
|---|---|---|---|
| ACC-001 | `internal/httpapi`, `internal/mcpserver`, `cmd/taskmesh-mcp` | `internal/httpapi/http_test.go`, `internal/mcpserver/server_test.go`, `cmd/taskmesh-mcp/main_test.go` | частично: transport-профили автоматизированы; 04.12.2026 на живом стенде полный цикл `create → claim → heartbeat → progress → artifact_put → complete` пройден из stock-клиента OpenCode через Remote MCP без адаптеров; Qwen не проверялся |
| ACC-002 | `internal/httpapi` | `internal/httpapi/http_test.go` (полный lifecycle), `tests/contract/contract_test.go` (документ и маршруты совпадают) | автоматизировано |
| ACC-003 | `internal/service/claim` | `internal/service/claim/service_test.go` (50 конкурентных claim) | автоматизировано |
| ACC-004 | `internal/service/claim` | claim нескольких независимых задач | автоматизировано |
| ACC-005 | `internal/service/claim` | `tests/acceptance/acceptance_test.go` (takeover) | автоматизировано |
| ACC-006 | `internal/service/runs` | `internal/service/runs/service_test.go`, `tests/acceptance` | автоматизировано |
| ACC-007 | `internal/store/postgres/idempotency.go` | `internal/store/postgres/idempotency_test.go`, `tests/acceptance/request_key_test.go` | автоматизировано |
| ACC-008 | `internal/service/tasks` (propagation) | `internal/service/tasks/propagation_test.go`, `tests/acceptance` | автоматизировано |
| ACC-009 | `internal/service/locks` | `internal/service/locks/manager_test.go` | автоматизировано |
| ACC-010 | `internal/service/locks` | `internal/service/locks/manager_test.go` | автоматизировано |
| ACC-011 | `internal/service/tasks` | `internal/service/tasks/service_test.go`, `tests/acceptance` | автоматизировано |
| ACC-012 | `internal/auth`, `internal/service/*` | `internal/store/postgres/auth/auth_test.go`, `internal/httpapi/http_test.go` | автоматизировано |
| ACC-013 | `internal/service/commands` | `internal/service/commands/service_test.go` | автоматизировано: cancel, replay и отсутствие дублей; рестарт API проверяется тем, что состояние живёт в PostgreSQL |
| ACC-014 | `cmd/taskmesh-mcp`, `docs/AGENT_PROTOCOL.md` | `cmd/taskmesh-mcp/main_test.go` | автоматизировано |
| ACC-015 | `scripts/backup.sh`, `scripts/restore.sh` | `scripts/live-check.sh`, ручной прогон на развёрнутом VPS | частично: ручной прогон 04.12.2026 на боевом хосте — restore в отдельную базу и отдельный каталог тома, совпали counts (tasks, runs, locks, idempotency, events), FK-целостность без сирот, 59 из 59 артефактов совпали по размеру и SHA-256; оговорки: `artifacts.storage_path` хранит абсолютный путь, поэтому переносимость восстановленной базы на чистый контур с другим корнем не подтверждена; `restore.sh` не создаёт целевую базу и защищает от затирания боевой только через `TASKMESH_RESTORE_CONFIRM`; скрипты работают через клиент внутри контейнера, потому что `pg_dump` 16 хоста отказывается работать с сервером 17 |
| ACC-016 | `internal/service/runs`, `internal/service/commands` | `tests/acceptance/acceptance_test.go` | автоматизировано |
| ACC-017 | `internal/service/claim` | `internal/service/claim/service_test.go`, `tests/acceptance` | автоматизировано |
| ACC-018 | `internal/service/runs`, `internal/service/commands` | `tests/acceptance/acceptance_test.go` | автоматизировано |
| ACC-019 | `internal/service/runs`, `internal/service/commands` | `tests/acceptance/acceptance_test.go`, `internal/mcpserver/server_test.go` | автоматизировано |
| ACC-020 | `internal/artifacts`, MCP `artifact_put`/`artifact_get` | `internal/artifacts/service_test.go`, `internal/mcpserver/server_test.go`, `tests/acceptance` | автоматизировано: REST multipart, MCP base64, checksum, лимиты и запрет mutation после finalize |
| ACC-021 | `internal/admin`, `cmd/taskmesh-admin` | `internal/admin/clean_database_test.go`, `cmd/taskmesh-admin/main_test.go` | автоматизировано |
| ACC-022 | `internal/service/tasks` (diagnostics), `internal/mcpserver` | `internal/service/tasks/service_test.go`, `internal/service/claim/service_test.go` | автоматизировано |
| ACC-023 | все request-key операции, включая создание артефакта (`internal/artifacts`, REST `POST /v1/runs/{id}/artifacts`, MCP `artifact_put`) | `tests/acceptance/request_key_test.go` (матрица сервисных команд и `TestArtifactRequestKeyMatrix`), `internal/artifacts/service_test.go`, `internal/httpapi/http_test.go`, `internal/mcpserver/server_test.go`, `internal/mcpserver/server_replay_test.go`, `internal/store/postgres/idempotency_test.go` | автоматизировано: same key/same fingerprint, другой payload и другой target проверяются на реальном PostgreSQL для сервисных команд и artifact upload в REST и MCP; concurrent replay — в `internal/artifacts/service_test.go`, `internal/httpapi/http_test.go` и `internal/mcpserver/server_replay_test.go`; replay после пересборки handler — `TestArtifactUploadReplaySurvivesARestart` в `internal/httpapi/http_test.go` и `TestArtifactPutReplaySurvivesARestart` в `internal/mcpserver/server_replay_test.go` (in-process пересборка handler на той же БД и том же artifact volume/root, без отдельного процесса). Для артефакта дополнительно проверяются отсутствие второго artifact, второго файла и новых событий, а также обязательность `X-Request-Key`. Внешнего контура у критерия нет. Оговорка: пункты 4 (concurrent) и 5 (restart) для артефакта покрыты в тестах `internal/artifacts`, `internal/httpapi` и `internal/mcpserver`, а не в `tests/acceptance/request_key_test.go`. Ключ managed runner (`runner-artifact:` + sha256 от run, имени, media type и sha256 контента) покрыт `internal/runner/artifacts_integration_test.go`: повтор загрузки через настоящий `httpapi` на реальном PostgreSQL даёт тот же artifact, один файл и не создаёт новых событий |
| ACC-024 | `internal/service/githandoff` | `internal/service/githandoff/service_test.go`, `tests/acceptance` | частично: валидация профилей, ref и SHA автоматизированы; 04.12.2026 на реальном SourceCraft подтверждены push уникального result ref, `complete` с base/head/ref и проверка reviewer'ом в чистом репозитории (fetch, ancestry от base); GitHub не проверялся |
| ACC-025 | `internal/service/githandoff`, `internal/service/commands` | `tests/acceptance/acceptance_test.go` (rework) | автоматизировано для серверной части; 04.12.2026 на реальном SourceCraft подтверждены `changes_requested` → новый Run с `continuation_of`, `review_id`, base = reviewed head и новой result ref, `approve`, replay старого `complete` и `lease_lost` для чужого ключа; не проверялись сценарий после истечения окна `prefer_original` и режим `original_only` |
| ACC-026 | `internal/service/githandoff` | `internal/service/githandoff/service_test.go` | автоматизировано |
| ACC-027 | `internal/service/githandoff`, `internal/artifacts` | `internal/service/githandoff/service_test.go` | автоматизировано для валидации bundle; 04.12.2026 на реальном SourceCraft bundle с выданным сервером ref собран без push, загружен артефактом с `X-Request-Key`, доставлен через `delivery=bundle`, скачан с совпадением SHA-256 и сделан fetch в чистый репозиторий с проверкой ancestry reviewer'ом; сервер ancestry и содержимое bundle не проверяет; large-bundle лимит не проверялся |
| ACC-028 | `internal/service/githandoff` | `internal/service/githandoff/service_test.go` | автоматизировано для server-side проверок; 04.12.2026 на живом стенде подтверждены отказы: allowlist хоста при создании профиля, `git_base_mismatch`, head == base, `git_ref_conflict` для чужой ref, конфликты delivery/artifact и patch-only результат; сервер НЕ проверяет base ancestry и uncommitted changes — это остаётся на reviewer/CI (GIT-004, GIT-010); ветка unique-violation дубликата ref отдельно не воспроизводилась |
| ACC-029 | `internal/runner` (salvage), `internal/service/runs`, `internal/store/postgres/runstore`, `internal/httpapi`, `internal/mcpserver` | `internal/runner/salvage_test.go`, `internal/service/runs/salvage_validation_test.go`, `internal/service/runs/salvaged_test.go`, `internal/store/postgres/runstore/runstore_test.go` | автоматизировано: публикация salvage под result_ref, bundle-fallback, отсутствие публикации без изменений, хранение отдельно от result/error, отбраковка чужого блока; на реальном PostgreSQL и локальных git-репозиториях; реальный Git host и поведение при недоступном source remote не проверялись |
| ACC-030 | `internal/service/tasks` (`GetDetail`), `internal/service/claim`, `internal/service/runs` (Events), `internal/httpapi`, `internal/mcpserver` | `tests/acceptance/findings_delivery_test.go` (REST+MCP паритет `task_get`/claim continuation/`event_list`), `tests/contract/findings_delivery_test.go` | автоматизировано: IMP-805–807, IMP-809; гейты fmt-check/vet/test/race/integration зелёные 2026-12-25 |
| ACC-031 | `internal/service/githandoff` (`HandoffForRun`, `git_available`, nullable Git-поля) | `internal/service/githandoff/handoff_test.go`, `internal/service/githandoff/service_test.go`, `tests/acceptance/findings_delivery_test.go` (NonGitCycle, GitHandoff) | автоматизировано: IMP-804, IMP-809; non-Git envelope 200 вместо `git_result_required` |
| ACC-032 | `internal/service/commands` (Review не пишет в instructions), `internal/service/claim` (snapshot) | `tests/acceptance/findings_delivery_test.go` (EmptyAndFindingShape, MultipleCycles), `internal/service/commands/service_test.go` | автоматизировано: IMP-807/806/809; workaround-append в задаче advance-base убран отдельной ревизией (IMP-810) |
| ACC-033 | `internal/service/claim` (continuation только при `tasks:read`), `internal/service/runs` (Events всегда по проекту принципала), `internal/store/postgres/eventstore` (ProjectID JOIN), `internal/service/tasks` | `tests/acceptance/findings_delivery_test.go` (Authorization, EventsProjectIsolation), `internal/service/claim/continuation_scope_test.go`, `internal/service/runs/events_isolation_test.go`, `internal/store/postgres/eventstore/eventstore_test.go` | автоматизировано: дефекты утечки найдены acceptance-тестами IMP-809 и исправлены до gate; claim без `tasks:read` проходит без continuation |
| ACC-034 | additive fields в `internal/httpapi`, `internal/mcpserver`, `internal/service/claim`; исторический формат событий в `internal/store/postgres/eventstore` | `internal/mcpserver/server_replay_test.go`, `internal/service/claim` replay-тесты (`TestClaimAfterChangesRequestedReturnsContinuation`), `internal/service/runs/terminal_test.go` (legacy event без phase читается) | автоматизировано: IMP-806/808/809; старые события без новых полей читаются, повтор review/claim по request key дубликатов не создаёт |

## Обслуживание и лимиты

Эти проверки не являются acceptance-критериями: очистка и лимиты не участвуют
в гарантиях claim, takeover и recovery. Таблица фиксирует фактическое покрытие,
не завышая статус критериев приёмки.

| Что | Реализация | Проверка | Статус |
|---|---|---|---|
| Retention staged-артефактов | `internal/maintenance`, `cmd/taskmesh-admin` | `internal/maintenance/maintenance_integration_test.go`, `internal/maintenance/maintenance_test.go`, `cmd/taskmesh-admin/main_test.go` | автоматизировано на реальном PostgreSQL: границы (finalized, активный Run с истёкшей арендой, review, ссылка из `run_git_results`), идемпотентность повторного и параллельного запуска, fault-injection, миграция `00002` на пустой и существующей схеме |
| Rate limit: общий бюджет идентичности | `cmd/taskmesh-server` | `cmd/taskmesh-server/main_test.go` | автоматизировано: REST и MCP расходуют один бюджет, идентичности изолированы |
| Rate limit: выгрузка неактивных bucket'ов | `internal/ratelimit` | `internal/ratelimit/ratelimit_test.go` | автоматизировано: выгружаются только полностью восполнившиеся bucket'ы, поведение `Allow` и `Retry-After` эквивалентно, фоновых goroutine нет |
| Лимит тела запроса в MCP | `internal/mcpserver` | `internal/mcpserver/limit_test.go` | автоматизировано: превышение лимита отклоняется до декодирования, тело в пределах лимита проходит |

## Как запустить проверки

```text
make check                                   # форматирование, vet, unit и race тесты
TEST_DATABASE_URL=... make integration       # integration тесты на PostgreSQL
```

Integration тесты никогда не пропускаются молча: без доступной базы прогон
падает.
