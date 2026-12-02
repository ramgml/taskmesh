# Managed runner

Managed runner — это агент, который берёт задачи с политикой исполнения
`managed` и выполняет их в изолированном рабочем каталоге. Сервер проверяет
capability `managed_execution` перед передачей запуска, поэтому обычный
универсальный клиент такую задачу взять не может (SPEC §17 EXEC-002).

## Что гарантирует раннер

| Требование | Как выполнено |
|---|---|
| Независимый heartbeat | Отдельная горутина продлевает lease, пока задача выполняется |
| Отдельный процесс на задачу | Исполнитель запускается в своей группе процессов |
| Изолированный рабочий каталог | Свой каталог на запуск, изоляция через `bwrap` |
| Остановка дерева процессов | Группа процессов получает `SIGTERM`, затем `SIGKILL` |
| Результат до подтверждения сервера | `complete` отправляется до удаления рабочего каталога |

## Сборка

```bash
# Нативно
make build

# Для другого узла
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 \
  go build -trimpath -ldflags "-s -w" -o taskmesh-runner ./cmd/taskmesh-runner
```

## Установка на узел

Одна команда ставит бинарь, конфигурацию, токен и запускает раннер:

```bash
# На узле или с рабочей машины
./deploy/runner/install.sh --url https://taskmesh.example.com --token-file ./runner.token
```

Токен раннера — отдельная identity с capability `managed_execution`:

```bash
taskmesh-admin agent --dsn "$TASKMESH_DATABASE_DSN" \
  --project alpha --name managed-runner \
  --scope tasks:read,tasks:execute --capability managed_execution
```

Ручная установка, если скрипт не подходит:

```bash
# 1. Бинарь и каталоги
sudo mkdir -p /opt/taskmesh-runner/{workspaces,logs}
sudo install -m 0755 taskmesh-runner /opt/taskmesh-runner/taskmesh-runner

# 2. Конфигурация (см. deploy/runner/config.example.json)
sudo install -m 0600 config.json /opt/taskmesh-runner/config.json

# 3. Токен
sudo install -m 0600 token /opt/taskmesh-runner/token

# 4. Запуск
/opt/taskmesh-runner/run.sh
```

Токен не попадает в конфигурацию: раннер читает его из `/opt/taskmesh-runner/token`
или из переменной `TASKMESH_RUNNER_TOKEN`.

## Конфигурация

| Поле | Смысл |
|---|---|
| `server_url` | Базовый URL API TaskMesh |
| `poll_interval` | пауза между двумя claim'ами; пока очередь пуста, пауза растёт |
| `idle_backoff_max` | верхняя граница паузы при пустой очереди (по умолчанию 60 с) |
| `executor` | Команда-исполнитель задачи |
| `isolation` | `bubblewrap` или `none` |
| `heartbeat_interval` | Период heartbeat |
| `lease_seconds` | Длительность lease |
| `poll_interval` | Пауза между попытками claim |
| `timeout` | Предел времени одной задачи |
| `publish_remote` | Remote для публикации результата; без него коммит остаётся локальным |

## Пустая очередь

Раннер забирает задачи опросом. Пока очередь пуста, пауза между claim'ами
удваивается: 5 с → 10 с → 20 с → 40 с → 60 с (`idle_backoff_max`). Первая
пауза короткая, поэтому задача, появившаяся сразу после простоя, всё равно
берётся за считанные секунды. Простой воркер не тратит сервер на запросы,
которые ничего не приносят.

Модель при этом не вызывается вообще: исполнитель запускается только после
успешного claim'а, поэтому пустая очередь не стоит ни одного токена модели.

## Исполнитель задачи

Исполнитель получает описание задачи в `task.json` рабочего каталога и в
стандартном вводе: идентификатор, заголовок, инструкции и критерии приёмки.
Он печатает JSON с результатом:

```json
{"outcome": "success", "summary": "что сделано", "checks": [{"name": "build", "status": "passed"}]}
```

Код возврата `0` означает успех, ненулевой — ошибку, которая уходит в сервер
как retryable-сбой с backoff.

### Исполнитель на базе агента pi

`deploy/runner/executor-pi.sh` передаёт задачу агенту pi: агент выполняет
инструкции в рабочем каталоге, его ответ сохраняется в `report.md`, а в
stdout попадает только JSON результата.

Агенту нужен его каталог конфигурации, поэтому в конфигурации раннера
указывается:

```json
{
  "executor": "/opt/taskmesh-runner/executor-pi.sh",
  "sandbox_home": "/root",
  "sandbox_writable_mounts": ["/root/.pi"],
  "sandbox_share_network": true,
  "executor_env": {
    "TASKMESH_PI_PROVIDER": "minimax",
    "TASKMESH_PI_MODEL": "MiniMax-M3.1-Flash",
    "TASKMESH_EXECUTOR_TIMEOUT": "600"
  }
}
```

| Поле | Значение |
|---|---|
| `sandbox_home` | `HOME` внутри песочницы: агенту нужен его каталог конфигурации |
| `sandbox_writable_mounts` | пути, которые песочница монтирует с правом записи; без них корень песочницы доступен только на чтение |
| `sandbox_share_network` | оставляет сетевой namespace хоста: агенту нужен доступ к API модели |
| `sandbox_mount_root` | каталог хоста с точками монтирования песочницы |
| `executor_env` | переменные окружения исполнителя: провайдер, модель и предел времени |

### Провайдер и модель агента

Провайдер с API, совместимым с OpenAI, подключается через `models.json` агента:

```json
{
  "providers": {
    "minimax": {
      "baseUrl": "https://api.minimax.io/v1",
      "api": "openai-completions",
      "models": [
        { "id": "MiniMax-M3.1-Flash", "name": "MiniMax M3.1 Flash" }
      ]
    }
  }
}
```

Ключ хранится в `~/.pi/agent/auth.json` под именем провайдера. Значения
секретов не попадают в конфигурацию TaskMesh, в логи и в артефакты.

### Повисание агента

Модельная служба не всегда закрывает поток ответа: агент остаётся ждать
соединение и никогда не завершается. От этого защищает предел времени
исполнителя (`TASKMESH_EXECUTOR_TIMEOUT`, по умолчанию 600 секунд): задача
падает с повторяемой ошибкой, возвращается в очередь и пробует снова. Ответ
агента пишется в `report.md`, его диагностика — в `agent.log`, оба файла
попадают в архив артефакта.

### Агент работает с TaskMesh через MCP

Раннер прокидывает исполнителю адрес сервера и свой токен в переменных
`TASKMESH_MCP_URL` и `TASKMESH_MCP_TOKEN`. Агент, умеющий работать с MCP,
подключается к серверу один раз:

```bash
pi mcp add taskmesh --url https://taskmesh.example.com/mcp \
  --bearer-token-env-var TASKMESH_MCP_TOKEN
```

Секрет в `mcp.json` не появляется: файл хранит только ссылку на переменную
окружения. После этого агент видит все 20 инструментов профиля MCP и может
создавать подзадачи, докладывать прогресс и завершать прогон сам.

Если агент завершил прогон через MCP, раннер не отправляет повторный
`complete`: он обнаруживает закрытый прогон и завершает работу без ошибки.

### Файлы результата

После успешного выполнения раннер упаковывает рабочий каталог в
`workspace.tar.gz` и загружает его в TaskMesh как артефакт прогона, а затем
загружает `report.md` отдельным артефактом. Файлы результата остаются
доступными после того, как рабочий каталог удалён.

### Узлы без изоляции

На узле, где нет user namespaces (`proot`, терминал на телефоне), настоящая
песочница невозможна: `bwrap` там работает как обёртка и монтирования не
выполняет. Для таких узлов изоляция отключается:

```json
{"isolation": "none"}
```

Тогда рабочий каталог задачи всё равно отдельный, а процесс выполняется в
своей группе, но корень файловой системы остаётся доступным на запись.

В задачах с Git-профилем раннер дополнительно делает коммит рабочего
каталога и публикует его под выданной сервером `result_ref`. Ancestry и
checks остаются на стороне reviewer'а: результат по определению
`self_reported` (SPEC §26 GIT-003).

## Ограничения узла

Раннер требует только `sh` и, для изоляции, `bwrap`. Если узел не даёт
namespace-изоляцию (например, `proot` без user namespaces), `bwrap` работает
как обёртка: рабочий каталог остаётся отдельным, а процессы — в своей
группе.

Раннер не переживает перезапуск узла: на узлах без systemd его нужно
запускать снова. На хосте с `systemd` используется обычный unit:

```ini
[Service]
ExecStart=/opt/taskmesh-runner/taskmesh-runner --config /opt/taskmesh-runner/config.json
Environment=TASKMESH_RUNNER_TOKEN_FILE=/opt/taskmesh-runner/token
Restart=always
```

## Проверка

```bash
# Раннер забирает задачи и докладывает о них
tail -f /opt/taskmesh-runner/logs/runner.log

# Жизненный цикл задачи на сервере
curl -s -H "Authorization: Bearer $TOKEN" \
  "$TASKMESH_SERVER_URL/v1/tasks/$TASK_ID" | jq '.task.status'
```
