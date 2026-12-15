# TaskMesh

TaskMesh — harness-neutral сервер задач для параллельной работы ИИ-агентов.

Сервер находится на VPS и поддерживает три стандартных клиентских профиля:

- **Remote MCP** через Streamable HTTP и bearer authentication;
- **stdio MCP** через один универсальный `taskmesh-mcp` client, если harness не поддерживает подходящий remote profile;
- **REST/OpenAPI** для агентов, которые умеют выполнять HTTP-запросы или shell-команды.

Подключение нового harness в рамках этих профилей не требует разработки отдельного адаптера или плагина. Универсальный MCP client не запускает harness и не содержит harness-specific логики. Дополнительные интеграции, обёртки и managed runner могут улучшать контроль выполнения, но не являются условием работы с задачами.

## Основные свойства

- агенты могут создавать, просматривать, захватывать и завершать задачи;
- один активный run на задачу;
- атомарный claim через PostgreSQL;
- leases и fencing tokens для безопасного переназначения;
- идемпотентные create, claim и state-transition команды;
- зависимости между задачами;
- advisory workspace и resource locks;
- Git handoff через GitHub/SourceCraft result refs, SHA verification и Git bundle fallback;
- структурированный возврат на доработку с новым Run и continuation прежнего commit;
- поддержка интерактивных desktop/CLI-сессий без обязательной обёртки;
- необязательный managed mode для автономного и строго изолированного выполнения;
- без web UI и без привязки к конкретному harness.

## Статус

Спецификация `v0.1` зафиксирована, MVP реализован по атомарному плану и влит в `main`.

Готово: доменная модель и правила переходов (IMP-002), схема PostgreSQL (IMP-101), конфигурация и наблюдаемость (IMP-103), bearer authentication и авторизация (IMP-104), идемпотентный store запросов (IMP-105), persistence задач, runs, событий, Git-результатов, reviews и artifacts (IMP-106), административный CLI (IMP-201), task-команды и dependency propagation (IMP-202), workspace и resource locks (IMP-203), Git handoff, dependency inputs и continuation (IMP-208), атомарный claim с fencing и takeover (IMP-204), ownership protocol, heartbeat и progress (IMP-205), complete/fail/block/release (IMP-206), cancel/review/resolve/requeue (IMP-207), artifact storage (IMP-301), OpenAPI-контракт (IMP-003), REST и MCP транспорты (IMP-401–405, IMP-501–505), протокол агента (IMP-506), deployment и backup (IMP-601, IMP-602) и acceptance-сценарии (IMP-701).

Проверки: `gofmt`, `go vet`, unit-тесты, `-race` и integration-тесты на реальном PostgreSQL 17. Все они прогоняются в CI на GitHub Actions ([`.github/workflows/ci.yaml`](.github/workflows/ci.yaml)) на `push` и `pull_request`. Ветка `main` защищена branch protection: изменения проходят через pull request с обязательными проверками.

## Документы

- [Полная спецификация](docs/SPEC.md) — нормативный источник истины;
- [Архитектурные решения](docs/DECISIONS.md) — выбранные варианты и их компромиссы;
- [План реализации](docs/IMPLEMENTATION_PLAN.md) — 39 атомарных задач, зависимости и acceptance gates;
- [Протокол агента](docs/AGENT_PROTOCOL.md) — harness-neutral инструкции для агентов;
- [Managed runner](docs/MANAGED_RUNNER.md) — исполнение managed-задач в изолированном рабочем каталоге;
- [Развёртывание на VPS](docs/DEPLOYMENT.md) — PostgreSQL, systemd-служба, Caddy и TLS;
- [Наблюдение за задачами](docs/OBSERVING.md) — что происходит, что сделано, что зависло;
- [Observer и интеграция с OpenCode](docs/OPENCODE_OBSERVER.md) — опциональные уведомления и inbox (OBS-SPEC-001 v0.5, Accepted); не меняет обязательные профили TaskMesh;
- [План реализации observer](docs/OBSERVER_IMPLEMENTATION_PLAN.md) — этапы центрального `taskmesh-observer` по OBS-SPEC-001; plugin и coordinator не входят;
- [Observer implementation notes](docs/OBSERVER_IMPLEMENTATION_NOTES.md) — canonical `event_key`/`result_key`/`event_id` и cursor-форматы с test vectors;
- [Живая проверка развёртывания](scripts/live-check.sh) — 25 проверок поведения API против боевого сервера;

Операционные сценарии (стенд, узлы, симптомы и что делать) собраны в скилле
`taskmesh-ops`: он ссылается на этот репозиторий и не дублирует документацию.
- [Трассировка acceptance criteria](docs/ACC_TRACEABILITY.md) — соответствие ACC-001…ACC-028 реализации и тестам;
- [Предложения по доведению TaskMesh](docs/IMPROVEMENT_PROPOSALS.md) — пробелы и приоритеты; не нормативный документ;
- [AGENTS.md](AGENTS.md) — правила для дальнейшей разработки.

## Технологический baseline

- Go `1.27+`; reference toolchain — `1.27.4`;
- `net/http` и OpenAPI-first contract;
- PostgreSQL, `pgx` и `goose` migrations;
- официальный MCP Go SDK для Remote MCP и универсального stdio client;
- отдельные binaries для server, `taskmesh-mcp` и `taskmesh-admin`;
- Docker Compose на VPS и Caddy для TLS termination.

Точные версии и API библиотек проверяются по актуальной документации перед реализацией.

## Запуск

```text
# Конфигурация: домен и пароль базы
cp deploy/.env.example deploy/.env && $EDITOR deploy/.env

# PostgreSQL и API; миграции применяются при старте контейнера
docker compose -f deploy/docker-compose.yml up -d --build

# Bootstrap чистого контура: project, agent и одноразовый токен
docker compose -f deploy/docker-compose.yml exec api taskmesh-admin bootstrap \
  --project alpha --agent worker --scope tasks:read,tasks:create,tasks:execute
```

API доступен только через Caddy: контейнер `api` не публикует порт наружу, а
TLS терминирует Caddy по имени домена из `.env`.

REST доступен на `/v1`, Remote MCP — на `/mcp`. Универсальный stdio client подключается к тем же серверам:

```text
taskmesh-mcp --url https://<domain>/mcp --token <token>
```

Инструкции для агента: [docs/AGENT_PROTOCOL.md](docs/AGENT_PROTOCOL.md). Контракт: [api/openapi.yaml](api/openapi.yaml).

## Проверка развёрнутого контура

```text
# Схема и identity
taskmesh-admin migrate --dsn "$TASKMESH_DATABASE_DSN"
taskmesh-admin bootstrap --dsn "$TASKMESH_DATABASE_DSN" \
  --project alpha --agent worker --scope tasks:read,tasks:create,tasks:execute

# Полный жизненный цикл: постановка, получение, heartbeat, progress, завершение
TASKMESH_SMOKE_TOKEN=<token> ./scripts/smoke.sh http://127.0.0.1:8090
```

Скрипт `scripts/smoke.sh` работает поверх REST и проверяет живой сервер: он
создаёт задачу, забирает её, продлевает lease, пишет progress-событие,
завершает run и убеждается, что задача освободилась.

## Административный CLI

Проекты, identities и credentials создаются через встроенный `taskmesh-admin`. Прямой SQL для этого не требуется.

```text
# Создать project и agent, вывести bearer token ровно один раз
taskmesh-admin bootstrap --project alpha --agent worker \
  --scope tasks:read,tasks:create,tasks:execute

# Дополнительные identities
taskmesh-admin project --name beta
taskmesh-admin agent --project beta --name reviewer --scope tasks:read,review

# Git remote profile без credentials
taskmesh-admin git-profile --project alpha --name default \
  --source git@example.com:src.git --result git@example.com:res.git \
  --branch main --allowed-hosts example.com

# Credential lifecycle
taskmesh-admin rotate --project alpha --agent worker
taskmesh-admin revoke --project alpha --agent worker

# Scopes и capabilities существующего агента
taskmesh-admin grants --project alpha --agent worker \
  --scope tasks:read,tasks:execute --capability http

# Список проектов и агентов
taskmesh-admin list --project alpha
```

Подключение к базе задаётся флагом `--dsn` или переменной `TASKMESH_DATABASE_URL`. В базе хранятся только token hashes; сырой token восстановить нельзя.

## Ближайший результат

MVP должен подтвердить Remote MCP на OpenCode `v2.4.3` и Qwen Code `0.24.6`, а также stdio MCP profile на Qwen через универсальный `taskmesh-mcp`. Во всех случаях агент создаёт задачу, атомарно захватывает её и отправляет результат без какого-либо harness-specific кода.
