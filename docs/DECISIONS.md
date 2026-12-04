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
