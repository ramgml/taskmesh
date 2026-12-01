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

Спецификация `v0.1` зафиксирована, реализация идёт по атомарному плану. Готово: доменная модель и правила переходов (IMP-002), схема PostgreSQL (IMP-101), конфигурация и наблюдаемость (IMP-103), bearer authentication и авторизация (IMP-104), идемпотентный store запросов (IMP-105), persistence задач, runs, событий, Git-результатов, reviews и artifacts (IMP-106), административный CLI (IMP-201).

## Документы

- [Полная спецификация](docs/SPEC.md) — нормативный источник истины;
- [Архитектурные решения](docs/DECISIONS.md) — выбранные варианты и их компромиссы;
- [План реализации](docs/IMPLEMENTATION_PLAN.md) — 39 атомарных задач, зависимости и acceptance gates;
- [AGENTS.md](AGENTS.md) — правила для дальнейшей разработки.

## Технологический baseline

- Go `1.27+`; reference toolchain — `1.27.4`;
- `net/http` и OpenAPI-first contract;
- PostgreSQL, `pgx` и `goose` migrations;
- официальный MCP Go SDK для Remote MCP и универсального stdio client;
- отдельные binaries для server, `taskmesh-mcp` и `taskmesh-admin`;
- Docker Compose на VPS и Caddy для TLS termination.

Точные версии и API библиотек проверяются по актуальной документации перед реализацией.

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
```

Подключение к базе задаётся флагом `--dsn` или переменной `TASKMESH_DATABASE_URL`. В базе хранятся только token hashes; сырой token восстановить нельзя.

## Ближайший результат

MVP должен подтвердить Remote MCP на OpenCode `v2.4.3` и Qwen Code `0.24.6`, а также stdio MCP profile на Qwen через универсальный `taskmesh-mcp`. Во всех случаях агент создаёт задачу, атомарно захватывает её и отправляет результат без какого-либо harness-specific кода.
