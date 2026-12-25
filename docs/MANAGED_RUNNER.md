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
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
  go build -trimpath -ldflags "-s -w" -o taskmesh-runner ./cmd/taskmesh-runner
```

### Образ контейнера

`make docker-runner` (то же самое, что
`docker build --target runner -f deploy/Dockerfile .`) собирает образ
`taskmesh-runner:local`: только раннер, без API и MCP-клиента. Он нужен на
узле, где удобнее контейнер, чем нативная установка.

Конфигурацию в образ не монтируют, поэтому все настройки передаются
переменными окружения; токен читается только из `TASKMESH_RUNNER_TOKEN`.

| Переменная | Смысл |
|---|---|
| `TASKMESH_RUNNER_TOKEN` | токен identity раннера (обязателен) |
| `TASKMESH_SERVER_URL` | базовый URL API TaskMesh |
| `TASKMESH_RUNNER_EXECUTOR` | команда-исполнитель задачи (обязательна) |
| `TASKMESH_RUNNER_WORKSPACES` | каталог рабочих пространств, по умолчанию `/var/lib/taskmesh/workspaces` |
| `TASKMESH_RUNNER_ISOLATION` | `none` для этого образа (см. ограничение ниже) |

```bash
docker run --rm \
  -e TASKMESH_SERVER_URL=https://taskmesh.example.com \
  -e TASKMESH_RUNNER_TOKEN="$(cat runner.token)" \
  -e TASKMESH_RUNNER_EXECUTOR=/usr/local/bin/executor.sh \
  -e TASKMESH_RUNNER_ISOLATION=none \
  -v "$PWD/executor.sh:/usr/local/bin/executor.sh:ro" \
  -v "$PWD/workspaces:/var/lib/taskmesh/workspaces" \
  -v "$PWD/taskmesh-workspace:/taskmesh-workspace" \
  taskmesh-runner:local
```

Каталоги `/var/lib/taskmesh/workspaces` и `/taskmesh-workspace` (точка
монтирования песочницы, `sandbox_mount_root`) уже созданы в образе и
принадлежат пользователю `taskmesh` (uid 10001). Если том создаёт Docker,
он принадлежит `root`, поэтому каталоги на хосте лучше создать заранее с
тем же uid: `install -d -o 10001 -g 10001 workspaces taskmesh-workspace`.

Ограничение: `bubblewrap` в образ не входит. Изоляция по умолчанию
(`isolation: bubblewrap`) требует user namespaces и дополнительных
`--security-opt` внутри контейнера, поэтому образ рассчитан на
`isolation: none` или на собственный executor. Полноценная песочница
ставится нативно через `deploy/runner/install.sh`.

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
| `report_timeout` | Предел времени отчёта о результате; отчёт переживает предел задачи, иначе сервер не узнает о провале |
| `publish_remote` | Remote для публикации результата; без него коммит остаётся локальным |

## Пустая очередь

Раннер забирает задачи опросом. Пока очередь пуста, пауза между claim'ами
удваивается: 5 с → 10 с → 20 с → 40 с → 60 с (`idle_backoff_max`). Первая
пауза короткая, поэтому задача, появившаяся сразу после простоя, всё равно
берётся за считанные секунды. Простой воркер не тратит сервер на запросы,
которые ничего не приносят.

Модель при этом не вызывается вообще: исполнитель запускается только после
успешного claim'а, поэтому пустая очередь не стоит ни одного токена модели.

## Git-обмен с задачей

Задача с Git-профилем выполняется в клоне исходного репозитория, а её
результат публикуется в репозитории результатов под отдельной веткой
`refs/heads/taskmesh/<task_id>/<run_id>` (SPEC §26).

Порядок работы раннера:

1. сервер выдаёт прогону `source_remote`, `result_remote`, `target_branch`,
   `base_commit` и уникальный `result_ref`;
2. раннер клонирует `source_remote` в рабочий каталог и выставляет
   `base_commit`;
3. исполнитель меняет код в этом клоне;
4. раннер коммитит изменения (`taskmesh: <title>`) и публикует коммит в
   `result_remote` под `result_ref`; перед публикацией история догружается,
   иначе remote отклоняет shallow-push;
5. сервер сверяет `base_commit`, `head_commit` и `result_ref` и записывает
   результат в `run_git_results`; отдаётся он через
   `GET /v1/runs/{id}/git-handoff`.

Агенту доступны переменные `TASKMESH_GIT_*` (`result_ref`, `base_commit`,
`source_remote`, `result_remote`, `target_branch`) и раздел `git` в `task.json`:
агент знает, куда уйдёт его работа.

### Fallback-доставка: bundle

Если Git-хост не принял коммит, раннер **не теряет код**: он собирает
`git bundle` того же коммита, загружает его артефактом (`result.bundle`,
`application/x-git-bundle`) и отправляет отчёт с `delivery=bundle` и
`bundle_artifact_id`. Сервер проверяет, что артефакт принадлежит этому же
прогону и финализирован, и записывает bundle-доставку в `run_git_results`.

Бандл содержит всю историю рабочей директории, поэтому `base_commit`
прогона — предок `head_commit`, и код проверяется как обычно.

Забрать код из бандла:

```bash
git init repo && cd repo
git fetch /path/to/result.bundle refs/taskmesh/result
git checkout FETCH_HEAD
```

Архив всего workspace (`workspace.tar.gz`) больше не создаётся, когда код
доставлен: он остаётся для провалившихся прогонов без Git-профиля и для
диагностики, но не заменяет Git-результат.

### Сбой исполнителя: salvage работы

Если исполнитель завершился ошибкой, раннер не теряет работу Git-задачи.
Перед отчётом о падении он коммитит workspace и публикует коммит под
`result_ref` этого прогона — тем же способом, что и успешный прогон. Если
remote не принял коммит, код доставляется bundle-артефактом с
`delivery=bundle`. Публикация выполняется, только когда `head` отличается от
`base_commit`.

Отчёт о падении содержит optional-блок `salvaged`:

```json
{
  "salvaged": {
    "base_commit": "0123456789abcdef...",
    "head_commit": "abcdef0123456789...",
    "result_ref": "refs/heads/taskmesh/TASK-123/RUN-456",
    "delivery": "remote"
  }
}
```

Блок не делает результат принятым: прогон остаётся `failed`, задача
возвращается в очередь по обычным правилам, review не создаётся, бюджет
попыток расходуется как при любом сбое. Архив workspace при этом всё равно
загружается: в нём остаются `report.md`, `agent.log` и файлы без `.git`.

Публикация best-effort, её ошибка только логируется. Окно публикации = остаток
дедлайна отчёта минус резерв (не более 20 с и не более половины остатка), но
не более 60 с. Push получает не более половины окна и не более 30 с; из доли
push и из бюджета bundle заранее вычтено ожидание закрытия пайпов сетевого
git-хелпера (5 с). Если доля push не больше ожидания — push пропускается,
bundle получает остаток. Если окно меньше 5 с — публикация пропускается,
failure-отчёт уходит всегда. Если остатка окна после вычитания ожидания
закрытия пайпов не хватает на минимальный шаг bundle (5 секунд), bundle не
запускается: публикация завершается без него, и работа остаётся доступной
только если push успел. Забрать код сбойного прогона можно через
`GET /v1/runs/{id}/git-handoff` или `task_get`: Run содержит поле
`salvaged`.

### Кто закрывает прогон

Прогон закрывает **раннер**: он коммитит работу, публикует её в Git и
отправляет отчёт о результате. Агент внутри задачи этого не делает — в
`task.json` ему передаётся `"close_run_by_runner": true`, и промпт исполнителя
запрещает вызывать `task_complete` и `task_fail`.

Если агент закрывает прогон сам, Git-результат теряется: сервер получает
`head_commit` агента, который не знает коммита своей работы. Сервер отвергает
такой результат (`the result does not change the base commit of the run`).

### Модель агента на узле

Исполнитель вызывает агента (`pi`) без указания модели, если модель не задана
в `executor_env`. Тогда агент берёт модель по умолчанию из своего
конфига — и если провайдер по умолчанию не работает, каждая задача падает с
одной и той же ошибкой (например, `404 page not found` от провайдера).

Поэтому модель задаётся явно в конфиге раннера:

```json
{
  "executor_env": {
    "TASKMESH_PI_PROVIDER": "minimax",
    "TASKMESH_PI_MODEL": "MiniMax-M3.1-Flash"
  }
}
```

Проверка на узле, без задачи:

```bash
printf 'Ответь одним словом: ок\n' | pi --print --no-session --mode text \
  --provider minimax --model MiniMax-M3.1-Flash
```

Если ответ не пришёл, дело в конфиге агента, а не в задаче.

### Хосты и allowlist

Хост Git-хоста — часть профиля проекта: `allowed_hosts` задаёт границу, за
которую воркер выйти не может (SPEC §26 GIT-003). Профиль с пустым
allowlist получает хосты своих remote'ов автоматически, а remote вне
allowlist сервер не примет.

```bash
# SourceCraft
taskmesh-admin git-profile --project alpha --name sourcecraft \
  --source https://git.sourcecraft.dev/ram56/taskmesh-results.git \
  --result https://git.sourcecraft.dev/ram56/taskmesh-results.git \
  --branch main --allowed-hosts git.sourcecraft.dev

# GitHub
taskmesh-admin git-profile --project alpha --name github \
  --source https://github.com/ramgml/taskmesh-results.git \
  --result https://github.com/ramgml/taskmesh-results.git \
  --branch main --allowed-hosts github.com
```

Команда обновляет профиль с тем же именем: второй профиль с тем же именем
сделал бы выбор профиля неоднозначным.

### Credentials узла

Git-credentials хранятся на узле исполнителя, а не в TaskMesh (SPEC §26
GIT-005). Два рабочих варианта:

```bash
# SSH-ключ узла (GitHub, SourceCraft)
git clone ssh://git@host/owner/repo.git
```

Ключ воркера называется нестандартно, поэтому хост прописан в
`~/.ssh/config` узла — иначе git его не подхватит:

```
Host github.com
	IdentityFile /root/.ssh/id_ed25519_taskmesh
	IdentitiesOnly yes

Host ssh.sourcecraft.dev
	IdentityFile /root/.ssh/id_ed25519_taskmesh
	IdentitiesOnly yes
```

# HTTPS с credential store узла
git config --global credential.helper store
printf 'https://user:token@host\n' > /root/.git-credentials
chmod 600 /root/.git-credentials
```

Один файл credentials узла может содержать несколько хостов — по строке на
хост, так что SourceCraft и GitHub работают через одну и ту же настройку.

Раннер, запущенный без `HOME` в окружении, не найдёт `~/.gitconfig`.
Поэтому для systemd-юнита задан `HOME=/root`, а на узле дополнительно
лежит системная конфигурация `/etc/gitconfig`:

```ini
[credential]
	helper = store --file=/root/.git-credentials
```

`GIT_TERMINAL_PROMPT=0` в окружении юнита запрещает git ждать пароль на
терминале: у раннера нет терминала, у него есть предел времени.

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

### Порядок монтирований песочницы

Песочница собирается так:

```
bwrap --unshare-all --die-with-parent --new-session \
      --ro-bind / /          # корень хоста, только чтение
      --dev /dev             # устройства песочницы
      --bind <workspace> <mount point>
      ...
      --tmpfs /tmp           # приватный writable /tmp на каждый прогон
```

Порядок обязателен: `--dev /dev` должен идти после `--ro-bind / /`, иначе
read-only-дерево хоста закрывает устройства песочницы. Тогда `/dev/null` — это
устройство хоста в read-only-системе, и его нельзя открыть на запись.

Приватный `tmpfs` на `/tmp` монтируется последним, после read-only-корня и
настроенных writable-mounts. Он нужен исполнителю с shell-инструментом: при
большом выводе команды `pi` пишет временный файл `/tmp/pi-bash-*.log`. Без
writable `/tmp` запись падает с `EROFS: read-only file system`, а процесс
исполнителя завершается с ошибкой.

Симптомы поломки:

- `spawn /usr/bin/bash EACCES` — инструмент `bash` агента не работает: при
  запуске дочернего процесса агент открывает `/dev/null`, а тот недоступен;
- `/dev/null: Permission denied` в stderr исполнителя — та же причина;
- `EROFS: read-only file system, open '/tmp/pi-bash-….log'` — у песочницы нет
  writable `/tmp`; агент падает при выводе команды больше ~100 КиБ;
- агент при этом работает: `read`, `write` и `edit` не требуют устройств.

Проверка на узле:

```bash
bwrap --unshare-all --ro-bind / / --dev /dev \
      /usr/bin/bash -c 'echo ok > /dev/null && echo null-ok'
```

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

Провал прогона не уничтожает работу: для Git-задачи раннер публикует коммит
под её `result_ref` (salvage), а файлы рабочего каталога загружаются
артефактами. Следующая попытка по-прежнему стартует от `base_commit`
задачи; автоматического продолжения от `head` сбойного прогона нет.
Зависимости проекта (`node_modules`, `dist`, `coverage`) в архив не
попадают: они восстанавливаются установкой проекта, а архив остаётся в
пределах лимита артефакта.

Каждая загрузка идёт с заголовком `X-Request-Key`: ключ выводится из
идентификатора прогона, имени артефакта, media type и sha256 содержимого,
поэтому повтор той же загрузки с тем же ключом возвращает уже сохранённый
артефакт (replay), а не создаёт второй файл. Раннер сам загрузку не
повторяет: replay срабатывает только при внешнем повторе того же запроса
(прокси, транспорт, оператор). Если содержимое под тем же именем изменилось,
ключ тоже меняется, и загрузка создаёт второй артефакт: это согласуется с
`docs/AGENT_PROTOCOL.md` (§9) и со схемой, где нет уникального индекса по
`(run_id, name)`.

Публикация Git-результата требует полной истории рабочего каталога: remote
отклоняет push shallow-клона (`shallow update not allowed`). Раннер
догружает историю перед публикацией, иначе результат задачи был бы потерян
после всей работы.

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
# systemd не раскрывает $(cat ...) в Environment=, поэтому токен читается
# обёрткой: TASKMESH_RUNNER_TOKEN_FILE не поддерживается.
ExecStart=/bin/sh -c 'TASKMESH_RUNNER_TOKEN="$(cat /opt/taskmesh-runner/token)" exec /opt/taskmesh-runner/taskmesh-runner --config /opt/taskmesh-runner/config.json'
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
