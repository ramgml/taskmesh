# Наблюдение за задачами

Три вопроса требуют ответа оператора: **что происходит сейчас**, **задача
сделана или нет**, **задача зависла**. Инструменты отвечают на них без чтения
логов.

## 1. Что происходит сейчас

```bash
taskmesh-admin tasks --dsn "$TASKMESH_DATABASE_DSN"
```

```
TASK                                 STATUS    POLICY  ATTEMPTS LEASE        TITLE
89acf4e8-cc49-400f-93c1-156df767eeb2 running   any     1/3      7m           smoke smoke-174161
c3564534-b1b3-4732-ab65-9da9e995020a done      managed 0/3      -            Собрать список модулей TaskMesh
```

| Столбец | Значение |
|---|---|
| `TASK` | идентификатор задачи |
| `STATUS` | состояние задачи: `ready`, `running`, `blocked`, `done`, `failed`, `cancelled`, `review` |
| `POLICY` | политика исполнения: `any`, `managed`, `manual` |
| `ATTEMPTS` | потраченные попытки из максимума |
| `LEASE` | сколько осталось до истечения аренды прогона; `-` — прогона нет |
| `TITLE` | заголовок задачи |

Фильтры: `--project alpha`, `--status running,blocked`, `--limit 100`,
`--json` — машинный вывод.

## 2. Задача сделана или нет

Состояние `done` означает, что прогон завершился успешно, а результат
сохранён. Подробности — в событиях задачи:

```bash
taskmesh-admin events <task_id> --dsn "$TASKMESH_DATABASE_DSN"
```

```
2026-12-02 03:25:55  task.claimed
2026-12-02 03:25:58  run.progress            summary=создан файл NOTES.md
2026-12-02 03:26:02  task.completed           outcome=success
```

Файлы результата лежат в артефактах прогона: раннер упаковывает рабочий
каталог в `workspace.tar.gz` и загружает его до завершения прогона.

## 3. Задача зависла

Аренда прогона продлевается heartbeat'ом. Если heartbeat пропал, аренда
истекает — это и есть признак зависания:

```bash
taskmesh-admin stale --dsn "$TASKMESH_DATABASE_DSN"
```

```
TASK                                 RUN                                  ATTEMPT EXPIRED      AGENT
89acf4e8-cc49-400f-93c1-156df767eeb2 230e451e-d779-4b12-91e8-14d7006af7d2 2      7m           0d22d487-…
```

Прогон с истёкшей арендой означает: исполнитель перестал подтверждать свою
живость. Дальше сервер поступает сам:

* задачу забирает другой исполнитель (takeover) — старый прогон больше не
  может изменить задачу, его fencing token отвергается;
* либо задача возвращается в очередь по backoff после истечения попыток.

Если стенд нужно разбудить вручную, порядок флагов важен: идентификатор
задачи идёт последним, иначе разбор флагов останавливается на нём.

```bash
# Отменить задачу с её прогоном: прогон закрывается, блокировки
# освобождаются, зависимые задачи блокируются.
taskmesh-admin cancel --project alpha --reason "исполнитель пропал" <task_id>

# Вернуть упавшую, отменённую или заблокированную задачу в очередь,
# увеличив бюджет попыток.
taskmesh-admin requeue --project alpha --additional-attempts 2 <task_id>
```

`requeue` работает только с задачей в состоянии `failed`, `cancelled` или
`blocked`: задача в состоянии `running` отменяется через `cancel`.

## 4. Что делала задача

```bash
taskmesh-admin events --dsn "$TASKMESH_DATABASE_DSN" <task_id>
```

```
2026-12-02 03:24:32  task.created
2026-12-02 03:39:32  task.claimed
2026-12-02 03:53:19  task.takeover           reason=lease_expired
2026-12-02 03:53:19  task.claimed
2026-12-02 04:08:50  task.cancelled          reason=исполнитель пропал
```

Событие `task.takeover` с причиной `lease_expired` означает, что исполнитель
пропал и задачу забрал другой.

## 5. Непрерывный просмотр

```bash
./scripts/watch.sh --interval 10
```

Скрипт каждые 10 секунд печатает состояние задач и прогоны с истёкшей
арендой. Он читает базу напрямую, поэтому работает на любом узле стенда, где
есть `taskmesh-admin` и `psql`.

## 6. На стороне исполнителя

Состояние раннера на узле:

```bash
tail -f /opt/taskmesh-runner/logs/runner.log
ps aux | grep [t]askmesh-runner
```

В логе видно claim, heartbeat, прогресс и завершение каждой задачи.

## 7. Обслуживание артефактов

Staged-артефакты — загруженные, но не финализированные — очищаются отдельной
командой:

```bash
taskmesh-admin maintenance staged --dsn "$TASKMESH_DATABASE_DSN" --dry-run
taskmesh-admin maintenance staged --dsn "$TASKMESH_DATABASE_DSN"
```

Команда удаляет только staged-артефакты неактивных Run. Активный Run защищён
даже с истёкшей арендой: очистка не выполняет takeover и не определяет
живость по TTL. Finalized-артефакты, события и idempotency records не
удаляются.

Команде нужен доступ к тому же artifact volume, что и у API; одного DSN
недостаточно. Запуск по расписанию описан в [DEPLOYMENT.md](DEPLOYMENT.md).
Очистка не является условием корректности API: её можно остановить без
влияния на claim, takeover и recovery.
