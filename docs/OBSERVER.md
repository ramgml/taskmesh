# Эксплуатация TaskMesh observer

Документ описывает установку, настройку, обслуживание и восстановление
`taskmesh-observer`. Общие сведения о развёртывании TaskMesh находятся в
[docs/DEPLOYMENT.md](DEPLOYMENT.md). Нормативные требования задаёт
[docs/OPENCODE_OBSERVER.md](OPENCODE_OBSERVER.md).

## 1. Состав узла

Узел observer'а содержит четыре части:

- бинарник `/opt/taskmesh/bin/taskmesh-observer`;
- отдельный системный пользователь `taskmesh-observer`;
- файл окружения `/etc/taskmesh/taskmesh-observer.env` с правами `0600`;
- службу systemd `taskmesh-observer.service`.

Caddy терминирует HTTPS и проксирует публичный listener на loopback.
PostgreSQL находится только в локальной или приватной сети. Наружу
публикуется только HTTPS через Caddy.

Observer не выполняет миграции при старте. Порядок развёртывания строгий:
роли PostgreSQL → views TaskMesh → `taskmesh-observer migrate` → служба.

## 2. Установка бинарника и пользователя

Соберите бинарник командой `make build`. Цель создаёт
`bin/taskmesh-observer` и остальные бинарники проекта. Команда `make smoke`
собирает бинарники и печатает их версии.

```bash
make build
sudo install -D -m 0755 bin/taskmesh-observer /opt/taskmesh/bin/taskmesh-observer
```

Создайте отдельного системного пользователя.

```bash
sudo useradd --system --home /var/lib/taskmesh-observer \
  --shell /usr/sbin/nologin taskmesh-observer
```

Каталог `/var/lib/taskmesh-observer` создаёт systemd через
`StateDirectory=taskmesh-observer` при первом запуске службы. Права каталога
задаёт `StateDirectoryMode=0750`. Пользователь не получает shell. Служба не
требует прав root и не сохраняет состояние на диске.

### 2.1. Файлы секретов и подключения

Секреты не передавайте аргументом командной строки или через `env VAR=...`.
Их видят другие процессы в `ps`. Храните секреты в отдельных файлах и
загружайте их в окружение до запуска команды.

Файлы секретов:

- `/etc/taskmesh/taskmesh-observer.env` — runtime-настройки observer'а;
  владелец `taskmesh-observer`, права `0600`;
- `/etc/taskmesh/taskmesh-observer-admin.env` — только
  `TASKMESH_OBSERVER_ADMIN_SECRET`; владелец `root:taskmesh-observer`, права
  `0640` или владелец `taskmesh-observer`, права `0600`;
- `/etc/taskmesh/taskmesh-observer-migrate.env` — только
  `TASKMESH_OBSERVER_MIGRATE_DSN`; владелец `root:taskmesh-observer`, права
  `0640` или владелец `taskmesh-observer`, права `0600`;
- `/etc/taskmesh/taskmesh-pg-admin.env` — параметры `PGHOST`, `PGPORT`,
  `PGUSER`, `PGPASSWORD`, `PGDATABASE` для команд `psql`, `pg_dump` и
  `pg_restore`; владелец `root`, права `0600`.

Создайте файл секретов и отредактируйте его на хосте.

```bash
sudo install -o root -g root -m 0600 /dev/null \
  /etc/taskmesh/taskmesh-pg-admin.env
sudoedit /etc/taskmesh/taskmesh-pg-admin.env
# содержимое:
# PGHOST=127.0.0.1
# PGPORT=5432
# PGUSER=taskmesh
# PGDATABASE=taskmesh
# PGPASSWORD=<пароль>
```

Файлы `admin` и `migrate` создайте так же с владельцем
`root:taskmesh-observer` и правами `0640`. Не включайте их значения в
runtime-файл observer'а. Файлы `admin` и `migrate` — операторские, а не
конфигурация службы: systemd не подключает их через `EnvironmentFile`.
Читает их пользователь `taskmesh-observer` (команды запускают через
`sudo -u taskmesh-observer`), если владелец файла `taskmesh-observer` с
правами `0600` или владелец `root:taskmesh-observer` с правами `0640`.

Загружайте файл через `set -a; . /path/file; set +a` в отдельном shell. Этот
способ не показывает значения в списке процессов. Не используйте
`env VAR="$SECRET"` и `VAR="$SECRET" cmd` в примерах и скриптах.

## 3. Роли PostgreSQL

Observer использует две роли:

- `taskmesh_observer_migrator` владеет схемой `observer` и применяет миграции;
- `taskmesh_observer` читает views TaskMesh и работает с таблицами `observer`.

Роли создаёт deploy-шаг, а не goose-миграция. Запустите скрипт от владельца
базы или superuser в той же схеме, где работают views TaskMesh. Параметры
подключения загрузите из файла `taskmesh-pg-admin.env`.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -v ON_ERROR_STOP=1 -f deploy/observer/provision_roles.sql
'
```

Скрипт создаёт роли в состоянии `NOLOGIN` и выдаёт права. Повторный запуск
безопасен. Если views TaskMesh уже существуют, скрипт выдаёт
`taskmesh_observer` право `USAGE` на схему и `SELECT` на пять views. Прав на
таблицы TaskMesh скрипт не выдаёт.

Включите `LOGIN` для роли. Задайте пароли отдельно. Не передавайте пароль в
командной строке. Используйте интерактивную команду `\password` в `psql`.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -c "ALTER ROLE taskmesh_observer LOGIN"
'
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -c "ALTER ROLE taskmesh_observer_migrator LOGIN"
'
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql
'
# внутри psql:
# \password taskmesh_observer
# \password taskmesh_observer_migrator
```

Пароли храните только в файле секретов или в менеджере секретов. Не
помещайте пароли в задачи, события, логи, артефакты и Git.

## 4. Порядок миграций

Порядок шагов: роли → миграция views TaskMesh → миграция схемы `observer` →
запуск службы. Миграцию views TaskMesh применяет обычный deploy TaskMesh.
Она работает и без ролей observer'а.

Миграции схемы `observer` запускает отдельная команда. Строка подключения
роли `taskmesh_observer_migrator` хранится в
`/etc/taskmesh/taskmesh-observer-migrate.env` в переменной
`TASKMESH_OBSERVER_MIGRATE_DSN`.

Создайте файл и задайте значение на хосте.

```bash
sudo install -o root -g taskmesh-observer -m 0640 /dev/null \
  /etc/taskmesh/taskmesh-observer-migrate.env
sudoedit /etc/taskmesh/taskmesh-observer-migrate.env
# содержимое:
# TASKMESH_OBSERVER_MIGRATE_DSN=postgres://taskmesh_observer_migrator:<пароль>@127.0.0.1:5432/taskmesh?sslmode=disable
```

Запустите миграцию с загрузкой файла в окружение.

```bash
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer-migrate.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer migrate
'
```

Runtime `taskmesh-observer serve` миграции не применяет. Runtime открывает один
pool от роли `taskmesh_observer` через `TASKMESH_OBSERVER_DATABASE_DSN`.
Runtime проверяет версию схемы при старте. При несовпадении версии runtime
завершается с ошибкой и требует выполнить `taskmesh-observer migrate`.

Не включайте `TASKMESH_OBSERVER_MIGRATE_DSN` в runtime-файл окружения. Задайте
переменную только в отдельном файле `taskmesh-observer-migrate.env`.

## 5. Файл окружения

Установите пример файла. Задайте владельца и права.

```bash
sudo install -o taskmesh-observer -g taskmesh-observer -m 0600 \
  deploy/observer/taskmesh-observer.env.example \
  /etc/taskmesh/taskmesh-observer.env
sudoedit /etc/taskmesh/taskmesh-observer.env
```

Проверьте права и владельца.

```bash
stat -c '%a %U:%G' /etc/taskmesh/taskmesh-observer.env
# ожидается: 600 taskmesh-observer:taskmesh-observer
```

Пример содержит заглушку пароля `CHANGE_ME_RUNTIME_ROLE_PASSWORD`. Замените
её на хосте. Публичный listener и admin listener слушают только loopback:
`127.0.0.1:8091` и `127.0.0.1:9091`.

Не храните в runtime-файле `TASKMESH_OBSERVER_ADMIN_SECRET` и
`TASKMESH_OBSERVER_MIGRATE_DSN`. Для них есть отдельные файлы из §2.1.
Секреты не попадают в unit file, репозиторий и командную строку.

## 6. Admin CLI

Команда `taskmesh-observer admin` управляет consumer'ами, токенами, project
allowlist и subscriptions. Команда работает только локально на хосте
observer'а. Она подключается к базе строкой от runtime-роли
`taskmesh_observer`. Consumer bearer token для admin-команд не принимается.

Для admin-команд нужна переменная `TASKMESH_OBSERVER_ADMIN_SECRET` длиной не
менее 32 символов. Это локальный маркер оператора. Значение проверяют только
на длину. Храните секрет в файле
`/etc/taskmesh/taskmesh-observer-admin.env` и не передавайте его в argv.

Создайте файл секрета.

```bash
sudo install -o root -g taskmesh-observer -m 0640 /dev/null \
  /etc/taskmesh/taskmesh-observer-admin.env
sudoedit /etc/taskmesh/taskmesh-observer-admin.env
# содержимое:
# TASKMESH_OBSERVER_ADMIN_SECRET=<секрет длиной не менее 32 символов>
```

Bootstrap создаёт consumer, allowlist и subscriptions. Сырой токен печатается
один раз. Загрузите runtime-файл и файл admin-секрета в child shell.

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

Сохраните токен в файл с правами `0600`. Повторно CLI токен не покажет.

Остальные команды запускайте с тем же безопасным префиксом. Не передавайте
`TASKMESH_OBSERVER_ADMIN_SECRET` аргументом `env` или в командной строке.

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

`rotate-token` инвалидирует старый токен сразу. `revoke` выключает consumer и
переводит его deliveries в статусе `pending` или `delivered` в `expired` в
одной транзакции. Каждая admin-операция пишет строку в
`observer.observer_audit` в той же транзакции.

## 7. Служба systemd

Установите unit. Перечитайте конфигурацию systemd.

```bash
sudo install -D -m 0644 deploy/taskmesh-observer.service \
  /etc/systemd/system/taskmesh-observer.service
sudo systemctl daemon-reload
sudo systemctl enable --now taskmesh-observer
systemctl status taskmesh-observer
```

Unit запускает `/opt/taskmesh/bin/taskmesh-observer serve` от пользователя
`taskmesh-observer`. Unit не содержит секретов и не запускает миграции.
`EnvironmentFile=/etc/taskmesh/taskmesh-observer.env` имеет права `0600`.

Unit использует `Restart=always` и `RestartSec=5`, а также `NoNewPrivileges`,
`ProtectSystem=strict`, `ProtectHome=true` и `PrivateTmp=true`. Unit задаёт
`StateDirectory=taskmesh-observer` и `StateDirectoryMode=0750`. Systemd
создаёт `/var/lib/taskmesh-observer` с владельцем `taskmesh-observer`.
`ReadWritePaths=/var/lib/taskmesh-observer` сохраняет каталог доступным для
записи при `ProtectSystem=strict`. Unit не имеет жёсткой зависимости
`Requires=docker.service`. PostgreSQL может работать в контейнере на этом
хосте или на отдельном хосте. При недоступности базы служба повторяет запуск.

Журнал службы:

```bash
journalctl -u taskmesh-observer -f
```

Остановка службы выполняет graceful shutdown. `systemctl stop` отправляет
SIGTERM. Служба прекращает приём новых запросов, завершает текущую транзакцию
и закрывает pool. Не используйте `kill -9` для штатной остановки.

```bash
sudo systemctl stop taskmesh-observer
```

Если unit перешёл в состояние `failed` после ошибки версии схемы или
неудачных рестартов, выполните `sudo systemctl reset-failed taskmesh-observer`
перед повторным запуском.

## 8. Caddy и сетевые границы

Файл `deploy/Caddyfile.observer` содержит отдельный vhost для
`{$OBSERVER_DOMAIN}`. Он терминирует HTTPS и проксирует запросы на
`127.0.0.1:8091`. Файл задаёт HSTS и `X-Content-Type-Options`.

Подключите файл к существующей конфигурации Caddy. Глобальный блок опций с
ACME e-mail и storage оставьте в основном Caddyfile. Caddy допускает только
один глобальный блок опций.

```bash
sudo install -D -m 0644 deploy/Caddyfile.observer \
  /etc/caddy/conf.d/observer.caddy
```

Добавьте import в основной `/etc/caddy/Caddyfile`:

```caddyfile
import /etc/caddy/conf.d/*.caddy
```

Задайте переменную `OBSERVER_DOMAIN` в окружении службы Caddy. Проверьте
конфигурацию. Перечитайте Caddy.

```bash
caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
sudo systemctl reload caddy
```

Правила доступа:

- HTTPS vhost принимает запросы observer API и проксирует их на
  `127.0.0.1:8091`;
- явный блок `http://{$OBSERVER_DOMAIN}` отвечает `403` и не проксирует
  запросы;
- admin listener `127.0.0.1:9091` не проксируется и не публикуется;
- PostgreSQL не публикуется наружу.

Особенности ACME. По документации Caddy автоматический HTTPS включает
challenge HTTP-01 и TLS-ALPN-01. Caddy выбирает один из доступных challenge и
переключается на другой при ошибке. Автоматический HTTPS не переопределяет
явную конфигурацию. Документация не гарантирует порядок маршрутов для
явного `http://` блока во всех версиях Caddy. В актуальных версиях Caddy
обработчик ACME HTTP-01 выполняется отдельно до пользовательских handler'ов.
Поэтому проверьте вашу версию Caddy на контуре.

Если ACME-запрос получает `403` от vhost, переключите HTTPS-vhost на
TLS-ALPN-01. Вставьте только блок `tls` внутрь существующего HTTPS-vhost.
Не заменяйте весь vhost: `encode` и `header` с HSTS и
`X-Content-Type-Options` должны остаться.

```caddyfile
tls {
	issuer acme {
		disable_http_challenge
	}
}
```

Директива `disable_http_challenge` требует Caddy версии 2.7 или новее.
Глобальный блок опций с ACME e-mail и storage остаётся в основном Caddyfile.
После изменения повторите `caddy validate` и проверку сертификата.

Обязательные проверки на контуре после установки и после изменений Caddy:

```bash
# 1. Синтаксис конфигурации Caddy.
caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
sudo systemctl reload caddy

# 2. Выпуск сертификата и срок действия.
openssl s_client -connect "$OBSERVER_DOMAIN:443" \
  -servername "$OBSERVER_DOMAIN" </dev/null 2>/dev/null \
  | openssl x509 -noout -issuer -subject -dates

# 3. Plain HTTP отклоняется и не проксируется.
curl -sS -I "http://$OBSERVER_DOMAIN/v1/observer/healthz"
# ожидается: HTTP/1.1 403 или отказ соединения; не 200 и не ответ API

# 4. HTTPS healthz отвечает 200.
curl -sS "https://$OBSERVER_DOMAIN/v1/observer/healthz"
# ожидается: {"status":"ok"}

# 5. Проверьте ACME HTTP-01 path в журнале Caddy при выпуске сертификата.
# Запрос к /.well-known/acme-challenge/ не должен получать 403 от vhost.
curl -sS -o /dev/null -w '%{http_code}\n' \
  "http://$OBSERVER_DOMAIN/.well-known/acme-challenge/check"
```

Проверьте журнал Caddy при первом выпуске сертификата.

```bash
journalctl -u caddy -f
```

## 9. Проверки readiness и metrics

Публичный listener отдаёт только liveness `/v1/observer/healthz`. Ответ не
проверяет базу и схему. Публичный listener возвращает `404` на `/readyz` и
`/metrics`.

Readiness и metrics доступны только на loopback admin listener
`127.0.0.1:9091`. Consumer API не отдаёт readiness и metrics даже
аутентифицированному consumer'у.

Проверьте admin listener локально:

```bash
curl -sS http://127.0.0.1:9091/readyz
# ожидается: {"status":"ready"}
curl -sS http://127.0.0.1:9091/metrics
curl -sS http://127.0.0.1:8091/v1/observer/healthz
# ожидается: {"status":"ok"}
```

Readiness проверяет доступность базы, версию схемы `observer`, чтение views
TaskMesh и таблиц `observer`. При отказе endpoint отвечает `503` с кодом
причины. Ответ не содержит DSN, SQL или stack trace.

Точка доступа `/metrics` отдаёт Prometheus text exposition с `# HELP` и `# TYPE`.
Запросы метрик к базе имеют ограниченный таймаут. При ошибке базы endpoint
отвечает `503` с общим текстом. Readiness при этом продолжает работать.

Метрики RET-003:

| Метрика | Тип | Метки | Смысл |
|---|---|---|---|
| `observer_pending_deliveries` | gauge | `consumer_id`, `project_id` | число deliveries со статусом `pending`; project берётся из события; серия без строк не выводится |
| `observer_oldest_pending_age_seconds` | gauge | нет | возраст самой старой pending delivery в секундах; `0`, если pending нет |
| `observer_event_lag_seconds` | gauge | нет | возраст самого старого события TaskMesh после durable `observer_state.read_cursor`; `0`, если observer догнал поток или курсор отсутствует |
| `observer_claim_conflicts_total` | counter | нет | число ответов API с кодом `already_claimed` |
| `observer_api_errors_total` | counter | `code` | число ошибочных ответов consumer API по коду ошибки |
| `observer_poll_duration_seconds` | histogram | `le` | длительность одного прогона reconcile/poll, включая ошибочные прогоны |

Метки ограничены `consumer_id`, `project_id` и `code`. Токены, DSN, SQL,
`request_key`, заголовки и свободный текст в метки не попадают.

Пока `observer_state.read_cursor` равен `NULL` (первый старт до первого
восстановления курсора), `observer_event_lag_seconds` равен `0`. Это
осознанное поведение первого старта. Оно не является ошибкой scrape.

IP rate limit считается по `RemoteAddr` и не доверяет `X-Forwarded-For`.
За Caddy все consumer'ы приходят с адреса `127.0.0.1` и делят один IP-бакет.
Учитывайте это при выборе `TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE`.
Поднимите лимит для общего трафика или задайте `0`, если нужен только
per-consumer лимит `TASKMESH_OBSERVER_RATE_LIMIT_PER_MINUTE`.

Сбор loopback-only метрик. Не публикуйте `/metrics` через Caddy. Используйте
один из вариантов:

- запустите Prometheus agent на том же хосте и scrape `127.0.0.1:9091`;
- используйте node_exporter textfile collector: сохраняйте ответ
  `curl -sS http://127.0.0.1:9091/metrics` в файл textfile collector на
  хосте;
- забирайте метрики через SSH-туннель:
  `ssh -L 19091:127.0.0.1:9091 user@observer-host`, затем scrape
  `127.0.0.1:19091/metrics` с рабочей станции.

## 10. Резервное копирование и восстановление

Observer хранит события, deliveries, snapshots и cursor в таблицах схемы
`observer` в базе TaskMesh. Поэтому один дамп базы даёт согласованный снимок
TaskMesh и observer'а (RET-005). Отдельный дамп схемы `observer` не нужен.

Канонический путь для TaskMesh и observer'а — цели `make backup` и
`make restore`. Они вызывают `scripts/backup.sh` и `scripts/restore.sh`.
`scripts/backup.sh` делает один дамп базы и архив артефактов. Таблицы
`observer` лежат в той же базе и попадают в дамп вместе с TaskMesh.

### 10.1. Создание снимка

Остановите службу observer'а. Для полной остановки writers остановите также
TaskMesh API на время снимка.

```bash
sudo systemctl stop taskmesh-observer
sudo systemctl stop taskmesh-server
```

Загрузите runtime-переменные TaskMesh из файла в окружение и запустите
каноническую команду `make backup` из корня репозитория. Не передавайте DSN
аргументом командной строки.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh.env
set +a
export TASKMESH_ARTIFACTS_ROOT=/var/lib/taskmesh/artifacts
export TASKMESH_BACKUP_DIR=/var/backups/taskmesh
export TASKMESH_POSTGRES_CONTAINER=taskmesh-postgres
exec make backup
'
```

Проверьте дамп. После проверки запустите службы снова.

```bash
sudo systemctl start taskmesh-server
sudo systemctl start taskmesh-observer
```

Ручной вариант без `make backup`. Используйте `pg_dump` версии не ниже версии
сервера и файл `taskmesh-pg-admin.env` из §2.1.

```bash
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
sudo mkdir -p "/var/backups/taskmesh/${STAMP}"
sudo bash -c "
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec pg_dump --format=custom --file=/var/backups/taskmesh/${STAMP}/database.dump
"
```

Для контейнера PostgreSQL без установленного клиента на хосте:

```bash
docker exec "${TASKMESH_POSTGRES_CONTAINER}" \
  pg_dump --format=custom --username=taskmesh --dbname=taskmesh \
  > "/var/backups/taskmesh/${STAMP}/database.dump"
```

### 10.2. Восстановление

Остановите службы перед восстановлением.

```bash
sudo systemctl stop taskmesh-observer
sudo systemctl stop taskmesh-server
```

`pg_dump` не хранит кластерные роли. На новом кластере создайте роли до
восстановления. Если роли уже есть, скрипт можно запустить повторно.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -v ON_ERROR_STOP=1 -f deploy/observer/provision_roles.sql
'
```

#### Вариант A: канонический `make restore`

`scripts/restore.sh` вызывает `pg_restore --clean --if-exists --no-owner`.
После такого восстановления владельцем схемы `observer` становится
восстанавливающий пользователь. Это ожидаемое последствие `--no-owner`.
После restore верните владельца схемы и проверьте права.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh.env
set +a
export TASKMESH_ARTIFACTS_ROOT=/var/lib/taskmesh/artifacts
export TASKMESH_POSTGRES_CONTAINER=taskmesh-postgres
export TASKMESH_RESTORE_CONFIRM=yes
exec make restore BACKUP=/var/backups/taskmesh/<метка>
'
```

Цель `make restore` передаёт значение `BACKUP` в `scripts/restore.sh`.
Запускайте команду из корня репозитория. Тот же результат даёт прямой вызов
`./scripts/restore.sh /var/backups/taskmesh/<метка>` с тем же окружением.

Верните владельца схемы и всех её объектов. Выполните этот блок от
суперпользователя PostgreSQL. Альтернатива: суперпользователь выдаёт
членство командой `GRANT taskmesh_observer_migrator TO taskmesh;`, после чего
блок может выполнять пользователь `taskmesh`. Без суперпользователя и без
членства в `taskmesh_observer_migrator` команда `ALTER ... OWNER TO` откажет
с ошибкой прав.

Этот блок возвращает владельца схемы, таблиц, секвенций, views и
materialized views. Владелец индексов совпадает с владельцем таблицы.

```bash
sudo bash -s <<'SCRIPT'
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -v ON_ERROR_STOP=1 <<'SQL'
ALTER SCHEMA observer OWNER TO taskmesh_observer_migrator;

DO $$
DECLARE
    obj record;
BEGIN
    FOR obj IN
        SELECT c.relname, c.relkind
        FROM pg_class AS c
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'observer'
          AND c.relkind IN ('r', 'p', 'S', 'v', 'm')
    LOOP
        CASE obj.relkind
            WHEN 'S' THEN
                EXECUTE format('ALTER SEQUENCE observer.%I OWNER TO taskmesh_observer_migrator', obj.relname);
            WHEN 'v' THEN
                EXECUTE format('ALTER VIEW observer.%I OWNER TO taskmesh_observer_migrator', obj.relname);
            WHEN 'm' THEN
                EXECUTE format('ALTER MATERIALIZED VIEW observer.%I OWNER TO taskmesh_observer_migrator', obj.relname);
            ELSE
                EXECUTE format('ALTER TABLE observer.%I OWNER TO taskmesh_observer_migrator', obj.relname);
        END CASE;
    END LOOP;
END
$$;
SQL
SCRIPT
```

#### Вариант B: ручной `pg_restore` с сохранением владельцев

Роли уже созданы. Запустите `pg_restore` без `--no-owner`. Этот вариант
сохраняет владельца схемы `observer` и владельцев объектов из дампа.

```bash
sudo bash -c "
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec pg_restore --clean --if-exists \
  --dbname=taskmesh /var/backups/taskmesh/${STAMP}/database.dump
"
```

Проверьте владельца схемы из §10.3. Если владелец не
`taskmesh_observer_migrator`, выполните `ALTER SCHEMA observer OWNER TO
taskmesh_observer_migrator`.

После восстановления снова провижиньте роли в обоих вариантах. Проверьте
`LOGIN`. Задайте пароли через `\password`.

```bash
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -v ON_ERROR_STOP=1 -f deploy/observer/provision_roles.sql
'
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -c "ALTER ROLE taskmesh_observer LOGIN"
'
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql -c "ALTER ROLE taskmesh_observer_migrator LOGIN"
'
sudo bash -c '
set -a
. /etc/taskmesh/taskmesh-pg-admin.env
set +a
exec psql
'
# внутри psql:
# \password taskmesh_observer
# \password taskmesh_observer_migrator
```

### 10.3. Проверка ролей и прав

Проверьте роли и владельца схемы.

```sql
SELECT rolname, rolcanlogin
FROM pg_roles
WHERE rolname IN ('taskmesh_observer', 'taskmesh_observer_migrator');
```

Обе роли должны иметь `rolcanlogin = t`.

```sql
SELECT nspowner::regrole
FROM pg_namespace
WHERE nspname = 'observer';
```

Владелец схемы должен быть `taskmesh_observer_migrator`.

Проверьте владельцев объектов схемы `observer`.

```sql
SELECT c.relname, c.relkind, pg_get_userbyid(c.relowner) AS owner
FROM pg_class AS c
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'observer'
  AND c.relkind IN ('r', 'p', 'S', 'v', 'm')
  AND pg_get_userbyid(c.relowner) <> 'taskmesh_observer_migrator';
```

Запрос должен вернуть `0` строк.

Проверьте права на пять views TaskMesh и таблицы схемы `observer`.

```sql
SELECT view_name, has_table_privilege('taskmesh_observer', view_name, 'SELECT') AS can_select
FROM unnest(ARRAY[
  'public.observer_project_metadata',
  'public.observer_task_metadata',
  'public.observer_run_metadata',
  'public.observer_run_git_metadata',
  'public.observer_event_metadata'
]) AS view_name;

SELECT has_schema_privilege('taskmesh_observer', 'observer', 'USAGE') AS schema_usage,
       has_table_privilege('taskmesh_observer', 'observer.observer_events', 'SELECT') AS events_select,
       has_table_privilege('taskmesh_observer', 'observer.observer_events', 'INSERT') AS events_insert,
       has_table_privilege('taskmesh_observer', 'observer.observer_deliveries', 'UPDATE') AS deliveries_update,
       has_table_privilege('taskmesh_observer', 'observer.observer_audit', 'INSERT') AS audit_insert,
       has_table_privilege('taskmesh_observer', 'observer.observer_audit', 'UPDATE') AS audit_update;
```

Все права на чтение и запись должны быть `t`. Право `audit_update` должно быть
`f`. Runtime-роль не получает право на таблицы TaskMesh.

### 10.4. Проверка курсора, доставок и событий

Проверьте durable cursor.

```sql
SELECT read_cursor, updated_at FROM observer.observer_state WHERE id = 1;
```

Сравните значение `read_cursor` с максимальным `source_cursor` в view
`observer_event_metadata`.

```sql
SELECT (SELECT read_cursor FROM observer.observer_state WHERE id = 1) AS read_cursor,
       max(source_cursor) AS max_source_cursor
FROM public.observer_event_metadata;
```

Проверьте deliveries по статусам и superseded.

```sql
SELECT status, count(*)
FROM observer.observer_deliveries
GROUP BY status
ORDER BY status;

SELECT count(*) AS superseded
FROM observer.observer_deliveries
WHERE superseded_at IS NOT NULL;

SELECT count(*) AS acked
FROM observer.observer_deliveries
WHERE status = 'acked';
```

Unacked deliveries (`pending` и `delivered`) должны сохраниться. Проверьте
согласованность `delivery_cursor` с журналом мутаций.

```sql
SELECT count(*) AS mismatched
FROM observer.observer_deliveries AS d
JOIN (
  SELECT delivery_id, max(mutation_seq) AS last_seq
  FROM observer.observer_delivery_mutations
  GROUP BY delivery_id
) AS m ON m.delivery_id = d.delivery_id
WHERE d.delivery_cursor <> m.last_seq;
```

Результат должен быть `0`.

Проверьте события и уникальность `event_key`.

```sql
SELECT count(*) AS events, count(DISTINCT event_key) AS event_keys
FROM observer.observer_events;

SELECT event_cursor, event_key, event_type, status, superseded_at
FROM observer.observer_events
ORDER BY event_cursor DESC
LIMIT 10;
```

Числа `events` и `event_keys` должны совпадать. Повторный poll после restore
не создаёт дубликаты благодаря уникальности `event_key`. Уникальное
ограничение `observer_events_event_key_key` защищает от повторной записи.

Проверьте claims и snapshots.

```sql
SELECT status, count(*) FROM observer.observer_dispatch_claims GROUP BY status;
SELECT snapshot_version, consumer_id, expires_at FROM observer.observer_snapshots ORDER BY snapshot_version;
SELECT count(*) FROM observer.observer_snapshot_items;
```

### 10.5. Версия схемы после restore

Проверьте версию схемы `observer`.

```sql
SELECT version_id, is_applied
FROM observer.goose_observer_version
ORDER BY id DESC
LIMIT 1;
```

Если версия схемы не совпадает с ожидаемой, запустите миграцию перед стартом
службы. Используйте файл `taskmesh-observer-migrate.env` из §2.1 и §4.

```bash
sudo -u taskmesh-observer bash -c '
set -a
. /etc/taskmesh/taskmesh-observer-migrate.env
set +a
exec /opt/taskmesh/bin/taskmesh-observer migrate
'
```

Runtime не мигрирует базу. При несовпадении версии `taskmesh-observer serve`
завершается с ошибкой. После нескольких неудачных рестартов systemd может
перевести unit в состояние `failed`. Сбросьте состояние перед повторным
стартом.

```bash
sudo systemctl reset-failed taskmesh-observer
sudo systemctl start taskmesh-server
sudo systemctl start taskmesh-observer
curl -sS http://127.0.0.1:9091/readyz
```

Ожидается ответ `{"status":"ready"}`. Если readiness отвечает `503`, проверьте
базу, роли, права на views и версию схемы.
