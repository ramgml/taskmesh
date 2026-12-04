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
