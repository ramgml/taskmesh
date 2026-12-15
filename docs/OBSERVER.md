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

Создайте отдельного системного пользователя и каталог состояния.

```bash
sudo useradd --system --home /var/lib/taskmesh-observer \
  --shell /usr/sbin/nologin taskmesh-observer
sudo install -d -o taskmesh-observer -g taskmesh-observer -m 0750 \
  /var/lib/taskmesh-observer
```

Пользователь не получает shell. Служба не требует прав root и не открывает
постоянных файлов на диске.

## 3. Роли PostgreSQL

Observer использует две роли:

- `taskmesh_observer_migrator` владеет схемой `observer` и применяет миграции;
- `taskmesh_observer` читает views TaskMesh и работает с таблицами `observer`.

Роли создаёт deploy-шаг, а не goose-миграция. Запустите скрипт от владельца
базы или superuser в той же схеме, где работают views TaskMesh.

```bash
psql "$TASKMESH_DATABASE_DSN" -v ON_ERROR_STOP=1 \
  -f deploy/observer/provision_roles.sql
```

Скрипт создаёт роли в состоянии `NOLOGIN` и выдаёт права. Повторный запуск
безопасен. Если views TaskMesh уже существуют, скрипт выдаёт
`taskmesh_observer` право `USAGE` на схему и `SELECT` на пять views. Прав на
таблицы TaskMesh скрипт не выдаёт.

Включите `LOGIN` для роли. Задайте пароли отдельно. Не передавайте пароль в
командной строке. Используйте интерактивную команду `\password` в `psql`.

```bash
psql "$TASKMESH_DATABASE_DSN" -c "ALTER ROLE taskmesh_observer LOGIN"
psql "$TASKMESH_DATABASE_DSN" -c "ALTER ROLE taskmesh_observer_migrator LOGIN"
psql "$TASKMESH_DATABASE_DSN"
# внутри psql:
# \password taskmesh_observer
# \password taskmesh_observer_migrator
```

Пароли храните только в файле окружения или в менеджере секретов. Не
помещайте пароли в задачи, события, логи, артефакты и Git.

## 4. Порядок миграций

Порядок шагов: роли → миграция views TaskMesh → миграция схемы `observer` →
запуск службы. Миграцию views TaskMesh применяет обычный deploy TaskMesh.
Она работает и без ролей observer'а.

Миграции схемы `observer` запускает отдельная команда. Передайте строку
подключения роли `taskmesh_observer_migrator` в
`TASKMESH_OBSERVER_MIGRATE_DSN`.

```bash
sudo -u taskmesh-observer env \
  TASKMESH_OBSERVER_MIGRATE_DSN="$TASKMESH_OBSERVER_MIGRATE_DSN" \
  /opt/taskmesh/bin/taskmesh-observer migrate
```

Runtime `taskmesh-observer serve` миграции не применяет. Runtime открывает один
pool от роли `taskmesh_observer` через `TASKMESH_OBSERVER_DATABASE_DSN`.
Runtime проверяет версию схемы при старте. При несовпадении версии runtime
завершается с ошибкой и требует выполнить `taskmesh-observer migrate`.

Не включайте `TASKMESH_OBSERVER_MIGRATE_DSN` в runtime-файл окружения. Задайте
переменную только в окружении оператора на время команды `migrate`.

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
`TASKMESH_OBSERVER_MIGRATE_DSN`. Эти значения задаёт оператор в окружении
команды. Секреты не попадают в unit file, репозиторий и командную строку.

## 6. Admin CLI

Команда `taskmesh-observer admin` управляет consumer'ами, токенами, project
allowlist и subscriptions. Команда работает только локально на хосте
observer'а. Она подключается к базе строкой от runtime-роли
`taskmesh_observer`. Consumer bearer token для admin-команд не принимается.

Для admin-команд нужна переменная `TASKMESH_OBSERVER_ADMIN_SECRET` длиной не
менее 32 символов. Это локальный маркер оператора. Значение проверяют только
на длину. Секрет задают через окружение, не через аргумент командной строки.

Bootstrap создаёт consumer, allowlist и subscriptions. Сырой токен печатается
один раз.

```bash
sudo -u taskmesh-observer env \
  TASKMESH_OBSERVER_DATABASE_DSN="$OBSERVER_DSN" \
  TASKMESH_OBSERVER_ADMIN_SECRET="$OBSERVER_ADMIN_SECRET" \
  /opt/taskmesh/bin/taskmesh-observer admin bootstrap \
    --name opencode-plugin \
    --project "$PROJECT_ID" \
    --subscription "$PROJECT_ID:review_ready,failed,blocked,cancelled"
```

Сохраните токен в файл с правами `0600`. Повторно CLI токен не покажет.

Остальные команды:

```bash
taskmesh-observer admin rotate-token --consumer-id "$CONSUMER_ID"
taskmesh-observer admin revoke       --consumer-id "$CONSUMER_ID"
taskmesh-observer admin allowlist add    --consumer-id "$CONSUMER_ID" --project "$PROJECT_ID"
taskmesh-observer admin allowlist remove --consumer-id "$CONSUMER_ID" --project "$PROJECT_ID"
taskmesh-observer admin subscription add    --consumer-id "$CONSUMER_ID" \
  --project "$PROJECT_ID" --event-types review_ready,done
taskmesh-observer admin subscription remove --consumer-id "$CONSUMER_ID" --project "$PROJECT_ID"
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
`ProtectSystem=strict`, `ProtectHome=true` и `PrivateTmp=true`. Unit не имеет
жёсткой зависимости `Requires=docker.service`. PostgreSQL может работать в
контейнере на этом хосте или на отдельном хосте. При недоступности базы
служба повторяет запуск.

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
- Caddy автоматически обслуживает ACME HTTP challenge для этого домена;
- admin listener `127.0.0.1:9091` не проксируется и не публикуется;
- PostgreSQL не публикуется наружу.

Проверьте, что plain HTTP отклоняется, а HTTPS работает.

```bash
curl -sS -o /dev/null -w '%{http_code}\n' "http://$OBSERVER_DOMAIN/v1/observer/healthz"
# ожидается: 403
curl -sS "https://$OBSERVER_DOMAIN/v1/observer/healthz"
# ожидается: {"status":"ok"}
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

## 10. Резервное копирование и восстановление

Observer хранит события, deliveries, snapshots и cursor в таблицах схемы
`observer` в базе TaskMesh. Поэтому один дамп базы даёт согласованный снимок
TaskMesh и observer'а (RET-005). Отдельный дамп схемы `observer` не нужен.

### 10.1. Создание снимка

Остановите службу observer'а. Для полной остановки writers остановите также
TaskMesh API на время снимка.

```bash
sudo systemctl stop taskmesh-observer
sudo systemctl stop taskmesh-server
```

Используйте `pg_dump` версии не ниже версии сервера. Клиент старее сервера
откажется работать. Если клиент хоста старее, используйте клиент внутри
контейнера PostgreSQL.

```bash
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
sudo mkdir -p "/var/backups/taskmesh/${STAMP}"
sudo pg_dump --format=custom --dbname="$TASKMESH_DATABASE_DSN" \
  --file="/var/backups/taskmesh/${STAMP}/database.dump"
```

Для контейнера:

```bash
docker exec "${TASKMESH_POSTGRES_CONTAINER}" \
  pg_dump --format=custom --username=taskmesh --dbname=taskmesh \
  > "/var/backups/taskmesh/${STAMP}/database.dump"
```

Проверьте дамп. После проверки запустите службы снова.

```bash
sudo systemctl start taskmesh-server
sudo systemctl start taskmesh-observer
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
psql "$TASKMESH_DATABASE_DSN" -v ON_ERROR_STOP=1 \
  -f deploy/observer/provision_roles.sql
```

Восстановите дамп в базу TaskMesh. Сохраняйте владельцев объектов, если роли
уже созданы. Параметр `--no-owner` допустим только при последующей ручной
проверке владельца схемы.

```bash
pg_restore --clean --if-exists --dbname="$TASKMESH_DATABASE_DSN" \
  "/var/backups/taskmesh/${STAMP}/database.dump"
```

После восстановления снова провижиньте роли. Проверьте `LOGIN`. Задайте
пароли через `\password`.

```bash
psql "$TASKMESH_DATABASE_DSN" -v ON_ERROR_STOP=1 \
  -f deploy/observer/provision_roles.sql
psql "$TASKMESH_DATABASE_DSN" -c "ALTER ROLE taskmesh_observer LOGIN"
psql "$TASKMESH_DATABASE_DSN" -c "ALTER ROLE taskmesh_observer_migrator LOGIN"
psql "$TASKMESH_DATABASE_DSN"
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
службы.

```bash
sudo -u taskmesh-observer env \
  TASKMESH_OBSERVER_MIGRATE_DSN="$TASKMESH_OBSERVER_MIGRATE_DSN" \
  /opt/taskmesh/bin/taskmesh-observer migrate
```

Runtime не мигрирует базу. При несовпадении версии `taskmesh-observer serve`
завершается с ошибкой. После миграции запустите службу.

```bash
sudo systemctl start taskmesh-server
sudo systemctl start taskmesh-observer
curl -sS http://127.0.0.1:9091/readyz
```

Ожидается ответ `{"status":"ready"}`. Если readiness отвечает `503`, проверьте
базу, роли, права на views и версию схемы.
