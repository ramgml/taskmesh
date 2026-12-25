# Развёртывание на VPS

Проверенная схема: Ubuntu 24.04, Docker для PostgreSQL, `taskmesh-server` как
системная служба, существующий Caddy как обратный прокси с TLS.

Итоговые адреса стенда:

| Служба | Адрес |
|---|---|
| API (REST) | `https://taskmesh.example.com/v1/...` |
| MCP (Streamable HTTP) | `https://taskmesh.example.com/mcp` |
| PostgreSQL | `127.0.0.1:5432` (только loopback) |
| API напрямую | `127.0.0.1:8090` (только loopback) |

## 1. PostgreSQL

```bash
PW=$(openssl rand -hex 24)
docker volume create taskmesh-pgdata
docker run -d --name taskmesh-postgres --restart unless-stopped \
  -e POSTGRES_USER=taskmesh -e POSTGRES_PASSWORD="$PW" -e POSTGRES_DB=taskmesh \
  -v taskmesh-pgdata:/var/lib/postgresql/data \
  -p 127.0.0.1:5432:5432 \
  --health-cmd "pg_isready -U taskmesh -d taskmesh" \
  --health-interval 10s --health-retries 10 \
  postgres:17-alpine -c max_connections=200
```

Пароль кладётся в `/etc/taskmesh/taskmesh.env` с правами `0640`. Он никогда не
попадает в задачи, события, логи и артефакты.

## 2. Сборка и установка сервера

Сборка на целевой машине занимает минуты на перегруженном VPS, поэтому бинарь
собирается заранее:

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
  -o taskmesh-server ./cmd/taskmesh-server
```

```bash
sudo install -D -m 0755 taskmesh-server /opt/taskmesh/bin/taskmesh-server
sudo install -D -m 0755 taskmesh-admin /opt/taskmesh/bin/taskmesh-admin
```

Контейнерный вариант (собранный образ) — `deploy/docker-compose.yml` и
`deploy/docker-compose.vps.yml`; второй поднимает только PostgreSQL и API,
проксирующий Caddy остаётся системным.

## 3. Конфигурация и служба

`/etc/taskmesh/taskmesh.env`:

```ini
TASKMESH_DATABASE_DSN=postgres://taskmesh:<пароль>@127.0.0.1:5432/taskmesh?sslmode=disable
TASKMESH_HTTP_ADDR=:8090
TASKMESH_ARTIFACTS_ROOT_DIR=/var/lib/taskmesh/artifacts
TASKMESH_LOG_LEVEL=info
TASKMESH_LOG_FORMAT=json
TASKMESH_HTTP_MCP_DISABLE_LOCALHOST_PROTECTION=true
```

`deploy/taskmesh.service` копируется в `/etc/systemd/system/taskmesh.service`:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now taskmesh
```

### Зачем нужен `TASKMESH_HTTP_MCP_DISABLE_LOCALHOST_PROTECTION`

Транспорт MCP из SDK защищается от DNS rebinding: если сервер слушает на
loopback, а в запросе указан публичный `Host`, запрос отвергается с
`403 Forbidden: invalid Host header`. Для опубликованного сервера за обратным
прокси это ложное срабатывание, поэтому защита отключается явно. Для локального
сервера, доступного только с машины, переменная остаётся выключенной — и
защита продолжает работать.

## 4. Миграции и identities

```bash
DSN=$(grep -oP '^TASKMESH_DATABASE_DSN=\K.*' /etc/taskmesh/taskmesh.env)

sudo -u taskmesh taskmesh-admin migrate --dsn "$DSN"

sudo -u taskmesh taskmesh-admin bootstrap --dsn "$DSN" \
  --project alpha --agent worker \
  --scope tasks:read,tasks:create,tasks:execute --capability http
```

Сырой токен выдаётся ровно один раз и сохраняется в файл с правами `0600`.
Для каждого независимого агента — своя identity:

```bash
taskmesh-admin agent --dsn "$DSN" --project alpha --name managed-runner \
  --scope tasks:read,tasks:execute --capability managed_execution
```

### 4.1. Роли PostgreSQL для observer

Полный эксплуатационный runbook observer'а: установка, служба, Caddy, metrics,
backup и restore — в [docs/OBSERVER.md](OBSERVER.md).

Если на стенде работает `taskmesh-observer`, сначала провижинятся роли БД.
Порядок: роли → миграция views TaskMesh → миграция схемы observer → запуск
службы.

Загрузите параметры подключения из файла с правами `0600` по
[docs/OBSERVER.md](OBSERVER.md), §2.1. Не передавайте пароль аргументом
командной строки.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -v ON_ERROR_STOP=1 -f deploy/observer/provision_roles.sql
'
```

Скрипт создаёт роли `taskmesh_observer_migrator` и `taskmesh_observer`, если их
нет, в состоянии `NOLOGIN`. Роль `taskmesh_observer_migrator` получает
`CREATE` на базу: схему `observer` создаёт observer-миграция от её имени,
владелец схемы — она же. Сам скрипт схему `observer` не создаёт.
Если views контракта observer уже существуют в текущей схеме, скрипт выдаёт
`taskmesh_observer` право `USAGE` на схему и `SELECT` на пять views.
Прав на таблицы TaskMesh он не выдаёт.

Запускайте скрипт с тем же `search_path`/схемой, что и TaskMesh-миграцию.
Иначе скрипт выдаст предупреждение `observer views not found in schema ...`
и не выдаст гранты.

Скрипт выполняется ролью с `CREATEROLE` и правом выдать `CREATE ON DATABASE`
(владелец базы или superuser).

Повторный запуск безопасен в любом порядке относительно views: недостающие
роли досоздаются, права перевыдаются.

Роли не создаёт goose-миграция. `LOGIN` и пароль оператор включает отдельно
через `ALTER ROLE ... LOGIN PASSWORD ...`. При восстановлении из бэкапа роли
провижинятся заново: `pg_dump` их не содержит.

Views используют `security_invoker` и требуют PostgreSQL 15+; проект
развёрнут на PostgreSQL 17.

### 4.2. Миграции схемы observer

`taskmesh-observer migrate` применяет миграции схемы `observer`. Команду
запускают от роли `taskmesh_observer_migrator`. Строку подключения передают в
`TASKMESH_OBSERVER_MIGRATE_DSN`.

`TASKMESH_OBSERVER_MIGRATE_DSN` должен указывать на роль
`taskmesh_observer_migrator` с включённым `LOGIN` и паролем: скрипт
провижининга создаёт роль в состоянии `NOLOGIN`, а без `LOGIN` подключение не
откроется и `CREATE SCHEMA observer` не пройдёт.

Храните строку подключения в отдельном файле с правами `0600`/`0640` (см.
[docs/OBSERVER.md](OBSERVER.md), §2.1 и §4). Файл должен принадлежать
`root:taskmesh-observer` с правами `0640` или
`taskmesh-observer:taskmesh-observer` с правами `0600`. Иначе пользователь
`taskmesh-observer` его не прочитает. Загрузите файл в окружение до запуска
команды.

```bash
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer-migrate.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer migrate
'
```

Runtime (`taskmesh-observer serve`) миграции не применяет. Runtime открывает
один pool с `TASKMESH_OBSERVER_DATABASE_DSN` от роли `taskmesh_observer`.
Runtime читает views TaskMesh и пишет таблицы observer через этот pool.
Runtime проверяет версию схемы observer при старте. При несовпадении версии
runtime завершается с ошибкой. Сообщение об ошибке требует выполнить
`taskmesh-observer migrate`.

Порядок провижининга: роли → views TaskMesh → `taskmesh-observer migrate` →
`taskmesh-observer serve`.

### 4.3. Локальный admin CLI observer

`taskmesh-observer admin` управляет consumer'ами observer'а: создаёт их,
выдаёт и отзывает токены, меняет project allowlist и subscriptions.
Команда работает только локально на хосте observer'а. Она подключается к БД
строкой `TASKMESH_OBSERVER_DATABASE_DSN` от runtime-роли
`taskmesh_observer`. Consumer bearer token для admin-команд не принимается.

Для admin-команд нужна переменная `TASKMESH_OBSERVER_ADMIN_SECRET` длиной не
менее 32 символов. Это маркер и подтверждение того, что команду запускает
локальный оператор: значение проверяется только на длину и ни с чем не
сверяется, сетевой аутентификацией оно не является. Реальная граница
admin-доступа — локальный CLI на хосте observer'а и доступ к DSN от
runtime-роли. Секрет задают только через окружение, не через аргумент
командной строки. Необязательный `TASKMESH_OBSERVER_ADMIN_SOCKET` задаёт
абсолютный путь локального Unix socket.

Bootstrap создаёт consumer, project allowlist и subscriptions и один раз
печатает сырой токен:

Храните admin-секрет в отдельном файле с правами `0600`/`0640`. Файл должен
принадлежать `root:taskmesh-observer` с правами `0640` или
`taskmesh-observer:taskmesh-observer` с правами `0600`. Иначе пользователь
`taskmesh-observer` его не прочитает. Загрузите runtime-файл и файл секрета в
окружение до запуска команды (см. [docs/OBSERVER.md](OBSERVER.md), §2.1 и
§6).

```bash
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin bootstrap \
  --name opencode-plugin \
  --project "$1" \
  --subscription "$1:review_ready,failed,blocked,cancelled"
' -- "$PROJECT_ID"
```

Токен сохраняют в файл с правами `0600`. Повторно CLI его не покажет.

Остальные команды используйте в полном виде с тем же префиксом загрузки
runtime-файла и файла admin-секрета. Позиционные аргументы передаются после
`--`, а внутри `bash -c` используются `"$1"` и `"$2"`.

```bash
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin rotate-token --consumer-id "$1"
' -- "$CONSUMER_ID"
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin revoke --consumer-id "$1"
' -- "$CONSUMER_ID"
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin allowlist add \
  --consumer-id "$1" --project "$2"
' -- "$CONSUMER_ID" "$PROJECT_ID"
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin allowlist remove \
  --consumer-id "$1" --project "$2"
' -- "$CONSUMER_ID" "$PROJECT_ID"
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin subscription add \
  --consumer-id "$1" --project "$2" --event-types review_ready,done
' -- "$CONSUMER_ID" "$PROJECT_ID"
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer.env
. /etc/taskmesh/taskmesh-observer-admin.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer admin subscription remove \
  --consumer-id "$1" --project "$2"
' -- "$CONSUMER_ID" "$PROJECT_ID"
```

`rotate-token` выдаёт новый токен и сразу инвалидирует старый. `revoke`
выключает consumer и переводит его deliveries в статусе `pending` или
`delivered` в `expired` в одной транзакции. Снятие subscription и удаление
проекта из allowlist так же истекают deliveries этого проекта.

По умолчанию команда печатает plain text. Флаг `--json` включает стабильный
JSON. Токен печатают только `bootstrap` и `rotate-token`, ровно один раз.
Каждая admin-операция пишет строку в `observer.observer_audit` в той же
транзакции, что и сама операция. Строка содержит `consumer_id`, операцию,
результат и hash канонических параметров; сырые токены и пароли в аудит не
попадают. Дополнительно команда пишет redacted structured log.

### 4.4. Настройки runtime observer'а

`taskmesh-observer serve` читает настройки из окружения. Некорректное значение
останавливает запуск до открытия listener'ов.

| Переменная | По умолчанию | Допустимый диапазон | Назначение |
|---|---|---|---|
| `TASKMESH_OBSERVER_POLL_INTERVAL` | `5s` | больше нуля | Пауза между прогонами reconcile-loop |
| `TASKMESH_OBSERVER_POLL_BATCH` | `100` | 1…1000 | Максимум audit-записей и задач в одной транзакции poll |
| `TASKMESH_OBSERVER_BODY_LIMIT_BYTES` | `65536` (64 KiB) | 1024…262144 (256 KiB) | Лимит размера тела запроса consumer API |
| `TASKMESH_OBSERVER_RATE_LIMIT_PER_MINUTE` | `600` | больше нуля | Лимит запросов на consumer, token bucket |
| `TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE` | `120` | 0 или больше | Лимит запросов на IP до аутентификации; `0` выключает IP-лимит |
| `TASKMESH_OBSERVER_CLAIM_TTL` | `30m` | больше нуля, не больше `2h` | Lease dispatch claim по умолчанию |

`TASKMESH_OBSERVER_CLAIM_TTL` задаёт срок lease нового dispatch claim. Heartbeat
продлевает lease, но не дальше `created_at + 2h`. Нулевое или отрицательное
значение останавливает запуск observer'а.

При старте reconcile-loop выполняет один прогон: он восстанавливает потерянный
`observer_state.read_cursor`, если это нужно, и продолжает опрос с интервалом
`TASKMESH_OBSERVER_POLL_INTERVAL`. Ошибка poll пишется в structured log и не
останавливает сервис.

IP-лимит считается по `RemoteAddr` и не доверяет `X-Forwarded-For`. Лимит
применяется до проверки bearer token, поэтому перебор токенов не создаёт
нагрузку на БД. `GET /v1/observer/healthz` IP-лимитом не покрыт.

Readiness `/readyz` и metrics `/metrics` отдаются только на loopback admin
listener `TASKMESH_OBSERVER_ADMIN_ADDR`. Публичный listener возвращает `404` на
эти пути. Отдельный Caddy vhost находится в `deploy/Caddyfile.observer`, unit
службы — в `deploy/taskmesh-observer.service`, пример окружения — в
`deploy/observer/taskmesh-observer.env.example`.

## 5. Обратный прокси

```caddy
taskmesh.example.com {
	reverse_proxy 127.0.0.1:8090
}
```

```bash
sudo systemctl reload caddy
```

Caddy сам получает сертификат Let's Encrypt, если DNS домена указывает на VPS.

## 6. Git-профиль проекта

Git-обмен включается профилем проекта: сервер выдаёт прогону ref и проверяет
формат результата, но не ходит в remote сам.

```bash
taskmesh-admin git-profile --dsn "$DSN" --project alpha --name sourcecraft \
  --source https://git.sourcecraft.dev/ram56/taskmesh-results.git \
  --result https://git.sourcecraft.dev/ram56/taskmesh-results.git \
  --branch main --allowed-hosts git.sourcecraft.dev

# другой хост — GitHub
taskmesh-admin git-profile --dsn "$DSN" --project alpha --name github \
  --source https://github.com/ramgml/taskmesh-results.git \
  --result https://github.com/ramgml/taskmesh-results.git \
  --branch main --allowed-hosts github.com
```

Хосты в `--allowed-hosts` — граница проекта: сервер не выдаст прогону remote
вне allowlist (SPEC §26 GIT-003). Пустой allowlist заполняется хостами
remote'ов автоматически. Повторный вызов с тем же именем обновляет профиль.

Профиль выдаётся задаче при постановке:

```bash
taskmesh-admin create-task --dsn "$DSN" --project alpha \
  --title "..." --instructions "..." \
  --git-profile sourcecraft --base-commit <sha исходного коммита>
```

Задачам с кодом, результат которых принимает reviewer, ставится
`--review-policy required`: успешный Run переводит задачу в `review`, а в
`done` её переводит отдельное review action (SPEC §18). Чтобы ревью было кому
провести, в проекте нужен identity со scope `review`. По умолчанию действует
`--review-policy none` — поведение прежнее.

`base_commit` — состояние, от которого стартует задача: сервер сверяет его с
ответом прогона, а ancestry проверяет уже reviewer (SPEC §26 GIT-003).
Credentials Git живут на узле исполнителя, в TaskMesh их нет (GIT-005);
подробности — в `docs/MANAGED_RUNNER.md`, раздел «Git-обмен с задачей».

## 7. Проверка

```bash
curl -sS https://taskmesh.example.com/readyz
TASKMESH_SMOKE_TOKEN=<токен> ./scripts/smoke.sh https://taskmesh.example.com
```

MCP-профиль проверяется любым MCP-клиентом:

```bash
taskmesh-mcp --url https://taskmesh.example.com/mcp --token <токен>
```

## 8. Резервное копирование

```bash
export TASKMESH_DATABASE_DSN="$DSN"
export TASKMESH_ARTIFACTS_ROOT=/var/lib/taskmesh/artifacts
export TASKMESH_BACKUP_DIR=/var/backups/taskmesh
export TASKMESH_POSTGRES_CONTAINER=taskmesh-postgres

./scripts/backup.sh
```

Клиент `pg_dump` на хосте должен быть не старше сервера: `pg_dump` 16 отказывается
работать с сервером 17. Если на хосте установлен только клиент 16, переменная
`TASKMESH_POSTGRES_CONTAINER` переключает сценарий на клиент внутри контейнера
PostgreSQL — его версия всегда совпадает с сервером.

Восстановление проверяют на отдельной базе, чтобы не затронуть рабочую:

```bash
export TASKMESH_POSTGRES_DB=taskmesh_restore_test
export TASKMESH_ARTIFACTS_ROOT=/tmp/taskmesh-restore-artifacts
export TASKMESH_RESTORE_CONFIRM=yes

./scripts/restore.sh /var/backups/taskmesh/<метка>
```

Артефакты копируются отдельно: каталог `TASKMESH_ARTIFACTS_ROOT_DIR` и
содержимое базы должны попадать в один снимок, иначе контрольные суммы
разъедутся.

## 9. Обслуживание staged-артефактов

Staged-артефакты, которые так и не были финализированы, занимают место в томе.
Их убирает внешняя команда обслуживания — фоновых задач в самом API нет:

```bash
sudo -u taskmesh taskmesh-admin maintenance staged --dsn "$DSN"
sudo -u taskmesh taskmesh-admin maintenance staged --dsn "$DSN" --dry-run
```

| Флаг | Значение |
|---|---|
| `--dsn` | строка подключения, как у остальных команд |
| `--ttl` | срок хранения staged-артефакта; по умолчанию `TASKMESH_ARTIFACTS_STAGED_TTL` (24 ч) |
| `--limit` | размер батча за один запуск (по умолчанию 50, не больше 1000) |
| `--dry-run` | только показать, что было бы удалено |

Команда удаляет только истёкшие staged-артефакты прогонов, которые уже не
`active`. Она **не** удаляет:

- `idempotency_records` — replay после рестарта, takeover и rework на них
  опираются;
- `task_events` — это аудит и источник cursor-чтения;
- финализированные артефакты;
- артефакты активного прогона, даже если `lease_expires_at` истёк: живым
  прогон делает только takeover, а не TTL;
- артефакты задач в статусе `review` и артефакты, на которые ссылается
  `run_git_results`.

Вместе с записью удаляется content, но путь пересобирается из идентификаторов
под artifact root: произвольный `storage_path`, symlink и файлы вне корня не
удаляются. Отдельно подчищаются orphan-файлы (`.upload-*` и content без записи
в БД), оставшиеся после падения между записью файла и коммитом метаданных;
они удаляются только по строго распознанной схеме путей и после TTL.

### Требования к `TMPDIR`

`TMPDIR` процесса `taskmesh-server` MUST лежать на диске с квотой, а не на
tmpfs. Загрузка артефакта сначала копируется во временный файл в
`os.TempDir()`, и только потом проверяются владение run и резервируется
request key: fingerprint запроса включает `sha256`, поэтому содержимое нужно
прочитать и захэшировать раньше, чем станет известен результат резервации
(SPEC §19 IDEM-001, §25 ART-002). Как следствие, любой аутентифицированный
агент со scope `tasks:execute` может, указав чужой или несуществующий run,
заставить сервер записать до лимита артефакта — по умолчанию 16 МиБ плюс один
байт (`limit+1`), до 32 МиБ при поднятом `ARTIFACTS_MAX_ARTIFACT_BYTES` — во
временный файл на каждый запрос; на tmpfs это уходит в память и может исчерпать
RAM хоста.

Файл удаляется на всех штатных путях отказа, но при аварийном завершении
процесса может остаться. `taskmesh-admin maintenance staged` такие файлы не
собирает: они лежат вне корня артефактов, поэтому очистку `TMPDIR` должно
обеспечивать окружение (tmpfiles/повторный запуск на диске с квотой).

### Где запускать

Нужен доступ и к той же базе, и к тому же тому артефактов, что у
`taskmesh-server`: без тома очистится только метаданные, а content останется.
`deploy/taskmesh-maintenance.service` и `deploy/taskmesh-maintenance.timer`
запускают команду каждые 6 часов:

```bash
sudo install -D -m 0644 deploy/taskmesh-maintenance.service \
  /etc/systemd/system/taskmesh-maintenance.service
sudo install -D -m 0644 deploy/taskmesh-maintenance.timer \
  /etc/systemd/system/taskmesh-maintenance.timer
sudo systemctl daemon-reload
sudo systemctl enable --now taskmesh-maintenance.timer
```

### Границы

Очистка не является условием корректности API: её можно остановить
(`systemctl disable --now taskmesh-maintenance.timer`) без влияния на claim,
takeover и завершение прогонов. Худшее последствие остановки — накопление
просроченных staged-файлов.

Не запускайте очистку одновременно с `scripts/backup.sh`: бэкап делает
последовательный дамп БД и `tar` тома, это не атомарный снимок. Удаление между
дампом и архивированием даст пару «БД без content» в резервной копии.

