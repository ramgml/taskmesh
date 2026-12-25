# Архитектурные решения TaskMesh

Дата baseline-фиксации: 2026-12-01.

Этот документ объясняет выбранные решения. Нормативные детали протокола находятся в [SPEC.md](SPEC.md).

## D1. Стандартные профили вместо обязательных адаптеров

**Решение.** Базовыми являются Remote MCP со Streamable HTTP и bearer authentication, стандартный stdio MCP через один универсальный `taskmesh-mcp` client и REST/OpenAPI. Harness-specific plugins, extensions и launch wrappers не требуются.

**Причина.** Пользователь должен иметь возможность подключить новый desktop-, IDE- или CLI-harness без предварительной разработки. Формулировка «любой MCP client» недостаточна: клиенты различаются transport и authentication capabilities.

**Цена.** Для stdio-only клиента нужен универсальный локальный protocol client. Он не запускает harness и не содержит адаптеров под конкретное приложение. Через универсальное подключение нельзя гарантировать управление процессом, точную привязку сессии и автоматическое определение workspace.

## D2. Подключение без разработки не означает отсутствие настройки

**Решение.** Допускается стандартная настройка MCP URL, credentials, generic MCP command или переменных окружения для HTTP. Написание нового кода не допускается как условие подключения.

**Ограничение.** Поддерживаются клиенты, совместимые хотя бы с одним профилем из спецификации. Полностью закрытое приложение без совместимого MCP profile, HTTP или shell не может быть автономным клиентом TaskMesh. Дополнительные standard auth flows добавляются без изменения предметного API.

## D3. PostgreSQL — единственный координатор ownership

**Решение.** Claim, смена ownership, fencing и resource locks выполняются в транзакциях PostgreSQL. API не хранит каноническое состояние в памяти.

**Причина.** Несколько агентов и несколько реплик API должны получать одинаковые гарантии без отдельного distributed lock service.

**Цена.** VPS и PostgreSQL образуют единый контур доступности; требуются backups и проверка восстановления.

## D4. Task и Run разделены

**Решение.** Task описывает работу, а Run — конкретную попытку. Каждый run хранит snapshot revision задачи, владельца, lease и fencing token.

**Причина.** Повторные попытки, истечение аренды и изменение брифа не должны стирать историю или смешивать результаты.

## D5. At-least-once вместо ложного exactly-once

**Решение.** Задача может быть выполнена повторно. Create, claim и state-transition команды TaskMesh используют request keys и возвращают сохранённый ответ при retry; heartbeat и progress имеют отдельные правила. Внешние побочные эффекты должны быть отдельно идемпотентными, проверяемыми или ручными.

**Причина.** После внешнего side effect и до `complete` возможны сбой процесса, сети или сервера.

## D6. Heartbeat не является условием универсального подключения

**Решение.** MCP/API предоставляют explicit heartbeat, а run activity может продлевать lease. Корректность не зависит от модели, помнящей о heartbeat: после takeover старый fencing token всё равно отклоняется.

**Цена.** Без клиентского supervisor нельзя гарантировать своевременный heartbeat и быстрое обнаружение исчезнувшего harness. TTL для coordinated runs может быть больше, чем для managed runs.

## D7. Истечение lease разрешает takeover

**Решение.** Само наступление `lease_expires_at` не выполняет гонку состояний в фоне. Новый claim атомарно закрывает истёкший run и повышает fencing token. Heartbeat текущего run может продлить аренду, если takeover ещё не произошёл.

**Причина.** Корректность не должна зависеть от работающего reaper. Heartbeat, claim и все остальные новые run mutations сериализуются блокировкой task row или эквивалентным conditional update.

**Следствие.** Пока нет takeover, истёкший, но всё ещё текущий run может быть восстановлен через heartbeat и может сдать результат. После takeover восстановление и сдача результата невозможны.

## D8. Workspace locks в универсальном режиме advisory

**Решение.** Клиент может передать `host_id + workspace_id`; read locks совместимы друг с другом, а write несовместим с любыми read/write locks того же ключа. Для задач, требующих workspace, идентификатор обязателен. Проверка сериализуется по workspace key, locks освобождаются при каждом выходе Run из active.

**Ограничение.** Без native integration или runner сервер не может проверить настоящий cwd, canonical path и фактические обращения к файлам. Locks координируют добросовестных участников, но не являются OS sandbox.

## D9. Managed mode необязателен

**Решение.** `execution_policy=any` разрешает универсальное MCP/HTTP-подключение. `execution_policy=managed` требует runner с управлением процессом и изолированным workspace.

**Причина.** Интерактивные desktop-сессии и автономные опасные задачи имеют разные требования к контролю.

## D10. Нет обязательного UI

**Решение.** Оператор и агенты используют MCP и API. Web dashboard не разрабатывается.

**Причина.** Основной пользователь системы — агент, а не человек с канбан-доской.

## D11. Результат агента не считается независимой проверкой

**Решение.** Universal-client результат получает уровень `self_reported`. Coding-результат может проходить review и внешний CI. Автоматический merge/deploy не входит в MVP.

## D12. Минимальная инфраструктура

**Решение.** В baseline используются один API service, PostgreSQL, Caddy и Docker Compose. Redis, Kafka, Kubernetes и отдельный scheduler отложены.

**Причина.** Основные гарантии уже обеспечиваются транзакциями PostgreSQL; дополнительная распределённая инфраструктура увеличила бы число failure modes без доказанной нагрузки.

## D13. Go как implementation baseline

**Решение.** Server, Remote MCP, универсальный `taskmesh-mcp` и administrative CLI реализуются на Go в одном module с отдельными entrypoints. Reference toolchain — Go `1.27.4`.

**Причина.** Статические binaries упрощают VPS deployment и установку generic MCP client; язык подходит для concurrent network services и позволяет не смешивать несколько runtime.

**Ограничение.** Go concurrency не заменяет PostgreSQL transactions. Ownership, fencing и locks остаются database-enforced. OpenAPI contract проверяется generated bindings и/или contract tests, поскольку Go HTTP API сам по себе не гарантирует синхронизацию схемы.

## D14. Git commits — канонический code handoff

**Решение.** Агенты обмениваются кодом через unique result refs на существующих GitHub/SourceCraft remotes. TaskMesh хранит profile ID, base/head SHA и refs, но не становится Git server и не требует прямого подключения reviewer к worker. Git bundle через artifacts является fallback при отсутствии push access.

**Причина.** Полный SHA даёт воспроизводимость и работает одинаково на разных хостах. Credentials остаются у соответствующих workers/reviewers/integrator.

**Ограничение.** Git handoff не устраняет semantic conflicts. Несколько прямых Git inputs требуют integration commit от внешнего integrator и self-reported manifest в Task revision; специальная integration Task не используется. Server проверяет состав manifest, а ancestry/checks подтверждают reviewer/CI. Approve не означает автоматический merge.

## D15. Доработка создаёт новый Run

**Решение.** `changes_requested` создаёт immutable review с findings и возвращает Task в `ready`. Следующий Run получает `continuation_of`, прежний head как base, новый fence и новую result ref. Поддерживаются `prefer_original`, `original_only` и `any`.

**Причина.** Результат и замечания остаются привязанными к конкретному SHA, а доработку может продолжить другой harness без восстановления прежней LLM-сессии.

**Ограничение.** Universal MCP не гарантирует push-уведомление. Исходный или новый worker узнаёт о доработке через claim/polling; preference timeout для `prefer_original` должен быть явно ограничен.

## D16. Без привязки задач к узлам

**Решение.** TaskMesh не вводит affinity между Task и узлом исполнителя. Отбор исполнителя идёт по capability (`required_capabilities`, `execution_policy`), а единственная существующая привязка — `assignment_policy` (`prefer_original` / `original_only`) между Task и агентом в сценарии review.

**Причина.** Исполнители одного класса взаимозаменяемы: одинаковый агент, одинаковый набор моделей и одинаковый доступ к артефактам. Жёсткая привязка ухудшает загрузку узлов, требует таймаутов и takeover для упавшего узла и усложняет claim-проверки, не давая выигрыша на однородном стенде. Разнообразие исполнителей выражается через capability, а не через адрес узла.

**Ограничение.** Если узлы станут неравнозначными (GPU, большие репозитории, локальные credentials), маршрутизация по адресу станет нужна. Бюджетный вариант на будущее — метки раннера и `required_labels` как soft-вариант; он не является частью baseline и требует синхронного изменения SPEC и миграции схемы.

## D17. Retention не трогает гарантии протокола

**Решение.** Idempotency records и события в baseline не удаляются. Staged-артефакты очищаются внешней командой обслуживания, а не фоновым процессом API; finalized-артефакты и данные активного Run не удаляются.

**Причина.** Replay по request key обязан возвращать тот же ответ после рестарта, takeover и последующих переходов (IDEM-002, CLAIM-009, REWORK-005), а события являются audit и основой cursor-чтения. Срок этих гарантий в SPEC не ограничен, поэтому любое TTL-удаление меняет протокол, а не освобождает место. Вынос очистки staged в отдельную команду не добавляет lifecycle в API и не делает её условием корректности claim, takeover или recovery.

**Ограничение.** Очистка требует доступа к тому же artifact volume и не может выполняться только по DSN. Её нельзя совмещать с backup: снимок БД и тома не атомарен. Rate limit остаётся per-process: при нескольких репликах эффективный лимит умножается на их число.

## D18. Сбойный Run публикует свою работу, но не становится результатом

**Решение.** Managed runner при ошибке исполнителя коммитит workspace Git-задачи и публикует коммит под `result_ref` этого Run; при отказе remote — отдаёт self-contained bundle. Блок `salvaged` передаётся в failure-отчёте, сервер хранит его отдельно от `result` и отдаёт в read model Run. Публикация best-effort. Окно публикации = остаток дедлайна отчёта минус резерв (не более 20 с и не более половины остатка), но не более 60 с. Push получает не более половины окна и не более 30 с; из доли push и из бюджета bundle заранее вычтено ожидание закрытия пайпов сетевого git-хелпера (5 с). Если доля push не больше ожидания — push пропускается, bundle получает остаток. Если окно меньше 5 с — публикация пропускается, failure-отчёт уходит всегда. Если остатка окна после вычитания ожидания закрытия пайпов не хватает на минимальный шаг bundle (5 секунд), bundle не запускается: публикация завершается без него, и работа остаётся доступной только если push успел.

**Причина.** Инцидент A-16: при retryable failure публикации не было, result_ref и result-repo оставались пустыми, а в `workspace.tar.gz` нет `.git`. Следующая попытка стартовала от `base_commit`, и работа восьми прогонов по ~2600 строк была потеряна. Публикация под уже выданным уникальным ref не меняет ownership/fencing и не требует новых сущностей.

**Что salvage не означает.** Это не принятый результат: Run остаётся `failed`, review не создаётся, `failed_attempts` и failure budget не меняются. Approve/merge по salvage запрещены; reviewer получает код как обычный commit, но решение принимает по отдельному Run.

**Альтернативы.**
- *Автоматическое продолжение в claim (`base_commit = head` предыдущего failed Run).* Отклонено: `base_commit` задачи должен быть принятым или явно интегрированным состоянием, иначе сбойная работа молча становится основой следующей попытки; это меняет §9.3, GIT-007/008 и review-семантику и требует отдельного решения.
- *Хранить только `workspace.tar.gz`.* Отклонено: архив без `.git` не даёт commit, ancestry и reviewer fetch, то есть не является Git handoff (GIT-010).
- *Считать salvage успешным результатом при частичном успехе.* Отклонено: противоречит RESULT-002 и скрывает сбой от review и failure budget.
- *Публиковать salvage без лимита времени.* Отклонено: публикация не должна задерживать failure-отчёт, иначе задача остаётся в `running` до истечения lease.

**Ограничение.** Salvage остаётся `self_reported`: сервер не проверяет fetchability и ancestry. Если remote недоступен и bundle не загрузился, работа попытки сохраняется только архивом без истории. Bundle-fallback требует доступного source remote: для полной истории нужен `fetch --unshallow`, поэтому при недоступном source работа не публикуется.

## D19. Observer — отдельный read-only сервис

**Решение.** Уведомления о переходах задач реализует отдельный сервис `taskmesh-observer` по OBS-SPEC-001 ([OPENCODE_OBSERVER.md](OPENCODE_OBSERVER.md)). Он работает на собственной схеме `observer` с outbox-таблицами и доставляет metadata-only события consumer'ам по HTTPS. Observer читает TaskMesh только через стабильные read-only views, не выполняет claim, review, requeue, cancel и не меняет TaskMesh state. Доставка at-least-once, дедупликация по `event_key`. Observer не выполняет auto-действий: ни auto-approve, ни auto-merge, ни auto-dispatch. Интеграция опциональна: её отключение не влияет на claim/complete/review и на обязательные профили `R-MCP`, `S-MCP` и `REST/OpenAPI`.

**Причина.** Уведомления и inbox нужны человеку и OpenCode, но не являются частью протокола задач. Отдельный сервис не добавляет Web UI, брокер сообщений и обязательный компонент в baseline. Read-only доступ через views и отдельная схема сохраняют единственный источник истины — PostgreSQL TaskMesh — и не дают observer'у возможности обойти review/fencing. Детерминированные ключи и at-least-once совместимы с рестартами и повторным poll без exactly-once для внешних side effects.

**Цена.** Появляются второй deploy-компонент, отдельные DB-роли `taskmesh_observer_migrator` и `taskmesh_observer`, отдельная схема и миграции. Нужны poll/snapshot reconciliation, версионированный per-consumer snapshot, журнал мутаций delivery (STORE-004, STORE-023) и retention версий snapshot. Snapshot может быть stale относительно TaskMesh, поэтому claim подтверждает состояние только на момент одного чтения, а окончательная защита остаётся за `task_review`.

**Ограничение.** Observer не является обязательным и не входит в baseline. Он не даёт файловой изоляции и не управляет процессами harness. Plugin, TUI и review coordinator остаются вне scope central observer; полная приёмка OBS-SPEC-001 без них не закрывается. Observer не удаляет idempotency records и события по TTL и не выполняет merge или production deploy.

## D20. Findings доставляются через read-модель immutable Review

**Решение.** `Review` — канонический immutable источник findings. Findings не
записываются в `Task.instructions`, `acceptance_criteria`, `context` или
`task_snapshot`; они проецируются без дублирования в `task_get` (`reviews[]`
и `last_review`), continuation в `task_claim`, событие `task.reviewed` с
`phase: "decision"` и публичный `run_git_handoff_get`. После `changes_requested`
воркер получает тот же Review с `review_id`, `continuation_of`,
`task_revision`, `head_commit`, `summary` и полным `findings`; для handoff без
Git read model возвращает `200`, `git_available: false`, Git-поля `null`, но
сохраняет Review/findings.

**Причина.** Канонический Review сохраняет привязку findings к `run_id`,
`task_revision` и проверенному head, а единая read-модель даёт одинаковую
доставку через REST и MCP. Запись findings в `instructions` нарушает
неизменность содержательного snapshot, запись в `task.context` использует
мутабельный нетипизированный JSONB и не является источником истины. Отдельная
`task_comments` сейчас избыточна для reviewer → worker доставки; она может
появиться позднее для общих обсуждений и ссылаться на `review_id`/`finding_id`.

## D21. Content revision отделена от lifecycle version

**Решение.** У Task два монотонных номера (вариант A из
`CONTENT_REVISION_PROPOSAL.md`). `Task.revision` — lifecycle version: растёт
на каждом успешном изменении строки и остаётся единственным
optimistic-concurrency token (`expected_revision` не переименовывается).
`Task.content_revision` — content identity: растёт только на содержательном
PATCH. Content fields — все поля `UpdateRequest`, кроме `RequestKey` и
`ExpectedRevision`, включая `priority`, `max_attempts`, add/remove dependency
и поля execution/assignment contract; status, current run, fencing,
`failed_attempts` и lease/lock данные её не меняют. Исторический backfill
миграции `00005`: `content_revision = revision`, immutable Review/Run/events
не переписываются.

`Run.task_revision`, `Review.task_revision` и `task_review.task_revision`
сохраняют legacy wire-имя, но означают content token
(`TaskSnapshot.content_revision`); аддитивные `content_revision` в
Task/Run/Review/continuation/Git handoff read model дают явное имя той же
величине. `Run.task_lifecycle_revision` — опциональная диагностика claim.
Continuation после `changes_requested` не блокируется расхождением
исторического token Review с текущим content: блок несёт token Review,
snapshot нового Run несёт актуальный content.

**Причина.** Одно поле `revision` смешивало concurrency token и идентичность
содержимого: reviewer приходилось передавать lifecycle token, а равенство
rework проверялось только сравнением JSON. Разделение сохраняет протокол
`expected_revision` и делает инвариант rework проверяемым одним числом.

**Цена.** Клиенты различают два номера; старый `task_revision` закрыт
документацией как content token. Observer views получили аддитивные
`content_revision`/`run_content_revision` (миграция `00006`), схему observer
и outbox-семантику это не меняет. Точная историческая lineage до миграции
не восстанавливается: backfill детерминирован, но консервативен.

## D22. Комментарии — отдельная immutable conversation-сущность

**Решение.** Короткие обсуждения по задаче хранятся в отдельной таблице
`task_comments` (миграция `00008`), а не в `Task.context`, не в findings и не
в `task_events.data` (SPEC §9.4 CMT-001..CMT-006). Комментарий неизменяем:
нет `PATCH`/`DELETE`/`edited_at`/soft delete в MVP. Автор — серверный
`principal.AgentID`, запись требует нового scope `tasks:comment`;
`tasks:create` и `review` write сами по себе не дают. Любой project
commenter может ссылаться на run/review/finding той же задачи (finding —
только со своим review); чужую ссылку сервис отклоняет `invalid_request`
без раскрытия. При административном удалении run/review ссылки
обнуляются (`SET NULL`, тело сохраняется), `author_id` — `RESTRICT` по
аналогии с run/review, задача удаляет комментарии каскадом. Событие
`task.commented` — metadata-only в той же транзакции; observer v1 тело не
получает и тип игнорирует. Preview в `task_get` ограничен
(`comments_limit` 0..100, по умолчанию 50, курсор по `(created_at, id)`
DESC); канонический полный доступ — отдельный cursor list. Один
`request_key` с тем же payload replay-ится между REST и MCP одним
canonical fingerprint, как у Review. Лимиты: body 16 KiB, cap 10 000 на
задачу (`comments_limit_reached`).

**Причина.** `ReviewFinding` описывает структурированное решение reviewer
по конкретному head и не подходит для произвольных сообщений до/between/
after review с авторством и хронологией. `Task.context` мутабелен и входит
в snapshot; тело в событиях смешивает audit с conversation и отдаёт
свободный текст observer. Отдельная таблица даёт append-only историю,
FK-ссылки и keyset pagination, не меняя канонический источник findings.

**Цена.** Новая таблица, scope и read-модель; команды-комментарий не
является lifecycle transition и не запускает review. Редактирование/
удаление (модерация) потребует отдельного решения с новой семантикой
событий и observer, а не добавления полей «на запас».
