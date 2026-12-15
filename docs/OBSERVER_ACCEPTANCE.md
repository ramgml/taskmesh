# Приёмка observer'а и трассировка ACC-OBS

## Назначение

Документ связывает критерии `ACC-OBS-001…ACC-OBS-031` из
[OPENCODE_OBSERVER.md §14](OPENCODE_OBSERVER.md#14-acceptance-criteria) с
тестами и ограничениями. Документ дополняет
[ACC_TRACEABILITY.md](ACC_TRACEABILITY.md): там описана приёмка TaskMesh, а
здесь — приёмка `taskmesh-observer` в объёме OBS-IMP-009.

Проверка выполнена 15.12.2026 на локальном тестовом PostgreSQL. Параметры
окружения:

- контейнер `taskmesh-pg` публикует PostgreSQL на `127.0.0.1:55433`;
- `TEST_DATABASE_URL` указывает на базу `taskmesh` в этом контейнере;
- тесты создают отдельную временную БД `tm_obs_test_*` на один тест;
- тесты создают временную БД восстановления `tm_obs_restore_*` для ACC-OBS-017;
- production rollout, боевой VPS и Caddy не входят в этот прогон.

Все применимые критерии проверяются без `t.Skip` в новых acceptance-тестах и
в существующих observer-тестах. Ниже указаны точные тесты и честный статус:
`автоматизировано`, `частично` или `non-applicable`.

## Таблица трассировки

| ACC | Применимость | Реализация | Проверка (файл::тест) | Статус/ограничение |
|---|---|---|---|---|
| ACC-OBS-001 | применим | `internal/observer/httpapi`, `internal/observer/store/postgres`, `internal/observer/dispatch` | `tests/observer/api_test.go::TestAPIProjectAllowlistIsolation`; `tests/observer/acceptance_test.go::TestAcceptanceACC001CrossProjectIsolation` | автоматизировано: snapshot, deliveries, ack и claim по `event_id` чужого проекта, ответы без данных проекта B |
| ACC-OBS-002 | non-applicable | OpenCode plugin | — | non-applicable: нет OpenCode plugin и UI в scope до plugin/coordinator |
| ACC-OBS-003 | частично: серверная часть применима | `internal/observer/httpapi`, `internal/observer/store/postgres` | `tests/observer/api_test.go::TestAPIDeliveriesReadReceipt`; `tests/observer/api_test.go::TestAPINoDuplicatesAndSecrets` | частично: сервер не делает ack при чтении, повторный GET идемпотентен; закрытие session/TUI/OpenCode и новая session — plugin/UI часть, non-applicable |
| ACC-OBS-004 | частично: серверная часть применима | `internal/observer/app`, `internal/observer/reconcile`, `internal/observer/store/postgres` | `tests/observer/acceptance_test.go::TestAcceptanceACC004RestartPreservesOutbox`; `tests/observer/poll_test.go::TestPollAuditAndSnapshotGiveOneIdentity`; `tests/observer/api_test.go::TestAPINoDuplicatesAndSecrets` | частично: рестарт observer и HTTP-сервиса in-process на той же БД, durable cursors, `pending`/`delivered` и отсутствие дублей при изменении `tasks.updated_at` автоматизированы; рестарт plugin и reconnect — non-applicable до plugin |
| ACC-OBS-005 | частично: серверная часть применима | `internal/observer/httpapi`, `internal/observer/store/postgres`, `internal/observer/reconcile` | `tests/observer/acceptance_test.go::TestAcceptanceACC005LostDeliveryCursor`; `tests/observer/reconcile_test.go::TestReconcileRecoversLostCursor`; `tests/observer/api_test.go::TestAPIDeliveriesReadReceipt` | частично: потеря клиентского `delivery_cursor`, повторный GET unacked deliveries, snapshot и дедупликация по `event_key` автоматизированы; plugin-часть (inbox, ack невидимого) — non-applicable |
| ACC-OBS-006 | non-applicable | OpenCode plugin/UI | — | non-applicable: toast-спам, системное attention и первое наполнение inbox относятся к plugin/UI; серверная доставка backlog не ack'ает автоматически (`TestAPIDeliveriesReadReceipt`), но критерий целиком не закрывается |
| ACC-OBS-007 | применим | `internal/observer/dispatch`, `internal/observer/store/postgres` | `tests/observer/acceptance_test.go::TestAcceptanceACC007TwoConsumersClaimSameResult`; `tests/observer/dispatch_test.go::TestDispatchClaimByDeliveryAndEvent`; `tests/observer/dispatch_test.go::TestDispatchClaimRace` | автоматизировано: два consumer'а, одно `review_ready`, один active claim, второй получает `already_claimed` |
| ACC-OBS-008 | применим | `internal/observer/dispatch`, `internal/observer/store/postgres`, `internal/observer/reconcile` | `tests/observer/acceptance_test.go::TestAcceptanceACC008LiveChecks`; `tests/observer/dispatch_test.go::TestDispatchClaimLiveCheck`; `tests/observer/dispatch_test.go::TestDispatchClaimRaceWithTaskMeshMutation`; `tests/observer/dispatch_test.go::TestDispatchClaimRejectsReviewedRunWithoutGit` | автоматизировано: `current_run_id = NULL` не ломает claim, `stale_revision` не создаёт claim и не supersede, старый `review_ready` после `changes_requested` и нового Run даёт `task_not_reviewable` и supersede |
| ACC-OBS-009 | non-applicable | `task_review` pipeline и plugin | — | non-applicable: координатор и plugin вне scope; идемпотентность `task_review` TaskMesh относится к приёмке TaskMesh, не к observer |
| ACC-OBS-010 | non-applicable | reviewer subagent и plugin | — | non-applicable: нет reviewer subagent, permission-профиля plugin и локального RPC до появления coordinator |
| ACC-OBS-011 | применим | `internal/observer/httpapi`, `deploy/observer/provision_roles.sql`, `migrations/00004_observer_views.sql` | `tests/observer/acceptance_test.go::TestAcceptanceACC011RuntimeRoleAndAPISurface`; `tests/observer/schema_test.go::TestObserverRuntimeRolePrivileges`; `tests/observer/schema_test.go::TestObserverRuntimeRoleRestrictions`; `tests/migrations/observer_views_test.go::TestObserverViewsExposeMetadataOnly`; `tests/observer/api_test.go::TestAPIAckDoesNotTouchTaskMesh`; `tests/observer/dispatch_test.go::TestDispatchClaimDoesNotTouchTaskMesh` | автоматизировано: SQL-отказы runtime-роли на `tasks`, `task_runs`, `task_events`, `task_reviews`, `run_git_results`, запрет чтения свободного текста через пять views, отсутствие TaskMesh-эндпоинтов и совпадение OpenAPI с observer API |
| ACC-OBS-012 | non-applicable | read-only Git identity coordinator'а | — | non-applicable: Git identity reviewer/coordinator вне scope до coordinator |
| ACC-OBS-013 | применим | `internal/observer/events`, `internal/observer/reconcile`, `internal/observer/httpapi`, `internal/observer/auth` | `tests/observer/acceptance_test.go::TestAcceptanceACC013SecretsNeverInPayloadOrLogs`; `tests/observer/api_test.go::TestAPINoDuplicatesAndSecrets` | автоматизировано: маркер-секрет в задаче, Run, checks, event data и artifact не попадает в payload, API, observer-таблицы и логи; payload содержит только поля EVT-001 |
| ACC-OBS-014 | применим | `internal/observer/httpapi`, `internal/observer/store/postgres` | `tests/observer/api_test.go::TestAPIAckIdempotency`; `tests/observer/api_test.go::TestAPIAckDoesNotTouchTaskMesh` | автоматизировано: replay по `request_key`, повтор ack без второй мутации, TaskMesh не меняется |
| ACC-OBS-015 | применим | `internal/observer/dispatch`, `internal/observer/store/postgres` | `tests/observer/dispatch_test.go::TestDispatchClaimLifecycle`; `tests/observer/dispatch_test.go::TestDispatchLeaseExpiryIsPersisted`; `tests/observer/dispatch_test.go::TestDispatchHeartbeatCapsLease`; `tests/observer/dispatch_test.go::TestDispatchIdempotency` | автоматизировано: `stale_claim_token`, `lease_expired`, `not_found`, release и complete, TTL 30m и предел 2h |
| ACC-OBS-016 | применим | `internal/observer/reconcile`, `internal/observer/source`, `internal/observer/store/postgres` | `tests/observer/reconcile_test.go::TestReconcileRecoversLostCursor`; `tests/observer/poll_test.go::TestPollAuditAndSnapshotGiveOneIdentity`; `tests/observer/poll_test.go::TestPollBatchCursorAndRestart`; `tests/observer/acceptance_test.go::TestAcceptanceACC004RestartPreservesOutbox`; `tests/observer/acceptance_test.go::TestAcceptanceACC005LostDeliveryCursor` | автоматизировано (серверная часть): восстановление `read_cursor`, snapshot reconciliation, дедупликация без влияния `updated_at`, сохранение unacked deliveries |
| ACC-OBS-017 | применим | `internal/observer/migrate`, `deploy/observer/provision_roles.sql`, observer-таблицы | `tests/observer/restore_test.go::TestObserverBackupRestoreAccOBS017` | частично: dump/restore, роли, grants, cursors, snapshots и повторный poll проверены на тестовом PostgreSQL; восстановление на боевом VPS и внешний контур не проверялись |
| ACC-OBS-018 | частично: серверная часть применима | `internal/observer/reconcile`, `internal/observer/store/postgres` | `tests/observer/api_test.go::TestAPINoSubscriptionNoDelivery`; `tests/observer/poll_test.go::TestPollUnknownProjectIsUnrouted`; `tests/observer/reconcile_test.go::TestReconcileSubscriptionsAreNotRetroactive` | частично: событие сохраняется, delivery не создаётся, auto-action отсутствует; клиентское состояние `unrouted` не является кодом observer API и относится к plugin |
| ACC-OBS-019 | применим | `internal/observer/events`, `internal/observer/reconcile`, `internal/observer/snapshot` | `tests/observer/poll_test.go::TestPollReviewPolicyNoneProducesNoReviewReady`; `tests/observer/poll_test.go::TestPollAuditAndSnapshotGiveOneIdentity`; `tests/observer/api_test.go::TestAPISnapshotDoneWithoutEvent`; `tests/observer/api_test.go::TestAPISnapshotCanonicalMetadataWithoutEvent`; `tests/observer/api_test.go::TestAPISnapshotParityAllStatuses` | автоматизировано: `review_ready` только при `review` и canonical run, `done` только по явной подписке, audit/snapshot дают один `event_key` |
| ACC-OBS-020 | применим | `internal/observer/reconcile`, `internal/observer/dispatch`, `internal/observer/store/postgres` | `tests/observer/acceptance_test.go::TestAcceptanceACC020SupersedeNewRunAndFingerprintReuse`; `tests/observer/dispatch_test.go::TestDispatchClaimLiveCheck`; `tests/observer/poll_test.go::TestPollSupersedesOldReviewReady`; `tests/observer/poll_test.go::TestPollSupersedesBeforeIssuingNewDeliveries`; `tests/observer/reconcile_test.go::TestReconcileSupersedesReviewAfterNewRun` | автоматизировано: supersede старого event/delivery, новый `event_key` нового Run, отклонение старого claim, повторный возврат к fingerprint не создаёт событие (EVT-004) |
| ACC-OBS-021 | частично | `internal/observer/httpapi`, `internal/observer/auth`, `deploy/Caddyfile.observer` | `tests/observer/acc021_test.go::TestAPIConsumerIsolationAndRevocation`; `tests/observer/metrics_test.go::TestObserverAdminMetricsAndIsolation`; `tests/observer/acceptance_test.go::TestAcceptanceACC023TokenLifecycleAndAdminBoundary`; `tests/observer/deploy_test.go::TestObserverCaddyfileStaticConfiguration` | частично: API-часть автоматизирована (изоляция токенов, revocation, отсутствие metrics/readiness в consumer API); Caddy/HTTPS/TLS и plain HTTP контур не проверялись. `TestObserverCaddyfileStaticConfiguration` — только статическая проверка файла, не доказательство поведения Caddy. Нужен чек-лист `docs/OBSERVER.md` §8 на контуре с Caddy |
| ACC-OBS-022 | применим | `internal/observer/httpapi`, `internal/observer/snapshots`, `internal/observer/store/postgres` | `tests/observer/api_test.go::TestAPIProjectAllowlistIsolation`; `tests/observer/api_test.go::TestAPILimitBoundaries`; `tests/observer/api_test.go::TestAPIDeliveriesPagination`; `tests/observer/api_test.go::TestAPISnapshotVersioningAndBindings`; `tests/observer/acceptance_test.go::TestAcceptanceACC025CursorTypeIsolation`; `internal/observer/httpapi/httpapi_test.go::TestInvalidQueryIsRejected`; `tests/observer/dispatch_test.go::TestDispatchGetByEvent` | автоматизировано: строгий JSON/query, границы `limit`, раздельные cursor'ы, изоляция проектов и consumer'ов |
| ACC-OBS-023 | применим | `cmd/taskmesh-observer`, `internal/observer/auth`, `internal/observer/httpapi` | `tests/observer/acceptance_test.go::TestAcceptanceACC023TokenLifecycleAndAdminBoundary`; `tests/observer/auth_test.go::TestObserverAuthBootstrapRotateRevoke`; `cmd/taskmesh-observer/admin_integration_test.go::TestAdminCLIConsumerLifecycle`; `cmd/taskmesh-observer/admin_test.go::TestWriteAdminOutput` | автоматизировано: CLI вывод JSON и plain содержит `obs_` ровно один раз, rotate инвалидирует старый token, revoke сразу запрещает доступ, consumer token не даёт admin-доступа |
| ACC-OBS-024 | применим | `internal/observer/dispatch`, `internal/observer/httpapi`, `internal/observer/store/postgres` | `tests/observer/dispatch_test.go::TestDispatchClaimByDeliveryAndEvent`; `tests/observer/dispatch_test.go::TestDispatchGetByEvent`; `tests/observer/acceptance_test.go::TestAcceptanceACC001CrossProjectIsolation` | автоматизировано: claim по `event_id` без delivery, nullable `delivery_id`, чтение через `GET /v1/observer/dispatches?event_id=...` без второго claim |
| ACC-OBS-025 | применим | `internal/observer/httpapi`, `internal/observer/snapshots` | `tests/observer/acceptance_test.go::TestAcceptanceACC025CursorTypeIsolation`; `tests/observer/api_test.go::TestAPIDeliveriesPagination`; `tests/observer/api_test.go::TestAPISnapshotVersioningAndBindings`; `internal/observer/httpapi/cursor_test.go::TestCursorTypeSwapIsRejected` | автоматизировано: `event_cursor`, `delivery_cursor` и `snapshot_cursor` невзаимозаменяемы, чужой snapshot cursor и malformed cursor дают `invalid_request` |
| ACC-OBS-026 | non-applicable | coordinator и plugin local RPC | — | non-applicable: `prepareReview`/`submitReview`, reviewer subagent и подтверждение человеком вне scope до coordinator |
| ACC-OBS-027 | применим | `internal/observer/events`, `internal/observer/reconcile`, `internal/observer/source`, `internal/observer/store/postgres` | `tests/observer/acceptance_test.go::TestAcceptanceACC027ReviewedProvenance`; `tests/observer/reconcile_test.go::TestReconcileEventWithoutRun`; `tests/observer/reconcile_test.go::TestReconcileSkipsRetryableFailedProvenance`; `tests/observer/poll_test.go::TestPollAuditAndSnapshotGiveOneIdentity`; `tests/observer/poll_test.go::TestPollPersistsRunTaskRevisionAboveInt32`; `tests/observer/api_test.go::TestAPISnapshotParityAllStatuses` | автоматизировано: `task.reviewed` с `resulting_status` `review` и `done` (approve) даёт разный provenance; retryable failed не даёт provenance; fallback `failed`; cancelled без Run не заимствует succeeded Run; `event_id` детерминирован из `event_key` |
| ACC-OBS-028 | применим | `internal/observer/snapshots`, `internal/observer/httpapi` | `tests/observer/api_test.go::TestAPISnapshotVersioningAndBindings`; `tests/observer/snapshot_test.go::TestSnapshotVersioningAndBinding`; `tests/observer/snapshot_test.go::TestSnapshotStatusFilter`; `tests/observer/snapshot_test.go::TestSnapshotExpiry`; `tests/observer/snapshot_test.go::TestSnapshotRetention`; `tests/observer/snapshot_test.go::TestSnapshotAllowlistIsEnforced` | автоматизировано: версия snapshot, `REPEATABLE READ`, filter binding, срок жизни, ownership consumer'а |
| ACC-OBS-029 | применим | `internal/observer/httpapi`, `internal/observer/store/postgres`, `internal/observer/reconcile` | `tests/observer/acceptance_test.go::TestAcceptanceACC029DeliveryPagination100`; `tests/observer/acceptance_test.go::TestAcceptanceACC020SupersedeNewRunAndFingerprintReuse`; `tests/observer/api_test.go::TestAPIDeliveriesPagination`; `tests/observer/api_test.go::TestAPIDeliveriesReadReceipt`; `tests/observer/api_test.go::TestAPIAckIdempotency`; `tests/observer/api_test.go::TestAPIAckStateErrors` | автоматизировано: 100 pending deliveries при `limit=50`, две страницы без пропусков после перехода части в `delivered`, последнее состояние в повторном GET, отсутствующий `seq`, отрицательный/malformed/чужой тип cursor, superseded delivery не actionable, но может быть acked |
| ACC-OBS-030 | применим | `internal/observer/reconcile`, `internal/observer/auth`, `internal/observer/dispatch` | `tests/observer/reconcile_test.go::TestReconcileSubscriptionsAreNotRetroactive`; `tests/observer/dispatch_test.go::TestDispatchClaimByDeliveryAndEvent`; `tests/observer/auth_test.go::TestObserverAuthRevokeExpiresDeliveries`; `tests/observer/auth_test.go::TestObserverAuthRemoveSubscriptionExpiresProjectDeliveries`; `tests/observer/auth_test.go::TestObserverAuthSubscriptionNarrowingExpiresRemovedTypes` | автоматизировано: нет backfill, `expired` не воскресают, snapshot по allowlist, claim по `event_id` требует enabled subscription |
| ACC-OBS-031 | применим | `migrations/00004_observer_views.sql`, `observer/migrations`, `deploy/observer/provision_roles.sql`, `internal/observer/app`, `internal/observer/migrate` | `tests/migrations/observer_views_test.go::TestObserverViewsMigrationWithoutRoles`; `tests/migrations/observer_views_test.go::TestObserverRolesProvisioning`; `tests/migrations/observer_views_test.go::TestObserverRoleProvisioningWithoutViews`; `tests/migrations/observer_views_test.go::TestObserverViewsMigrationGrantsExistingRole`; `tests/observer/schema_test.go::TestObserverSchemaMigratesAndReruns`; `tests/observer/schema_test.go::TestObserverSchemaOwnership`; `tests/observer/schema_test.go::TestObserverRuntimeRolePrivileges`; `tests/observer/service_test.go::TestObserverServiceRefusesUnmigratedSchema`; `tests/observer/acceptance_test.go::TestAcceptanceACC004RestartPreservesOutbox`; `tests/observer/acceptance_test.go::TestAcceptanceACC011RuntimeRoleAndAPISurface`; `tests/observer/restore_test.go::TestObserverBackupRestoreAccOBS017` | автоматизировано на тестовом PostgreSQL: порядок roles → views migration → observer migration → service, ownership и grants, runtime service на роли `taskmesh_observer`; production deploy не выполнялся |

## Non-applicable

Следующие критерии явно не закрываются observer-тестами до появления
OpenCode plugin и review coordinator:

- **ACC-OBS-002** — маршрутизация execution directory из OpenCode session и CWD
  `~/aero-admin`. Это поведение plugin.
- **ACC-OBS-006** — ограничение toast/attention на большом backlog и первое
  наполнение inbox. Сервер хранит события и deliveries без auto-ack, но
  критерий описывает UI/plugin поведение.
- **ACC-OBS-009** — потерянный ответ `task_review`, replay с `request_key` и
  повторный review. Это контур `task_review` pipeline и plugin.
- **ACC-OBS-010** — reviewer subagent, его permission-профиль и показ findings
  человеку до подтверждения. Reviewer subagent отсутствует до coordinator.
- **ACC-OBS-012** — read-only Git identity reviewer'а и запрет push/force-push
  из coordinator. Git identity вне scope observer'а.
- **ACC-OBS-026** — локальные RPC `prepareReview`/`submitReview`, разделение
  plugin и coordinator, `task_review` после подтверждения человеком и
  отсутствие auto-approve. Pipeline вне scope до coordinator.

Plugin/UI-части **ACC-OBS-003**, **ACC-OBS-005** и **ACC-OBS-006**
non-applicable. Серверные части **ACC-OBS-003** и **ACC-OBS-005** применимы и
автоматизированы (см. таблицу). **ACC-OBS-006** целиком зависит от plugin/UI.
Проверки TUI, follow binding, reviewer subagent и `task_review` pipeline также
не автоматизированы и не маскируются под покрытые.

## Команды проверки

Запускайте команды из корня worktree. Для integration-тестов используйте
тестовый PostgreSQL на `55433` и контейнер `taskmesh-pg`.

```bash
gofmt -l $(git ls-files '*.go')
git diff --check
go test ./...
go test -race ./...
```

Integration и baseline TaskMesh:

```bash
TEST_DATABASE_URL='postgres://taskmesh:taskmesh@127.0.0.1:55433/taskmesh?sslmode=disable' \
  TASKMESH_POSTGRES_CONTAINER=taskmesh-pg \
  make integration
```

Observer race integration:

```bash
TEST_DATABASE_URL='postgres://taskmesh:taskmesh@127.0.0.1:55433/taskmesh?sslmode=disable' \
  TASKMESH_POSTGRES_CONTAINER=taskmesh-pg \
  go test -race -tags=integration -count=1 \
  ./internal/observer/... ./tests/observer/... ./cmd/taskmesh-observer/...
```

Targeted acceptance-тесты с повтором:

```bash
TEST_DATABASE_URL='postgres://taskmesh:taskmesh@127.0.0.1:55433/taskmesh?sslmode=disable' \
  TASKMESH_POSTGRES_CONTAINER=taskmesh-pg \
  go test -tags=integration -count=3 -run '^TestAcceptance' ./tests/observer/...
```

Сборка и smoke:

```bash
make build && make smoke
```

После интеграционных прогонов проверьте остатки тестовых объектов в
PostgreSQL: не должно быть баз `tm_obs_test_*`, `tm_obs_restore_*` и схемы
`observer` в базе `taskmesh`. Роль `taskmesh_observer` может существовать как
известный остаток среды.

## Ограничения и что не проверено

- **Caddy и HTTPS (ACC-OBS-021).** Caddy-бинарник отсутствует на тестовом
  хосте. Статический тест `TestObserverCaddyfileStaticConfiguration` проверяет
  только текст `deploy/Caddyfile.observer`. Он не проверяет TLS, ACME,
  сертификат, реальный ответ `403` на plain HTTP и проксирование HTTPS.
  Обязательный чек-лист находится в `docs/OBSERVER.md` §8. Критерий имеет
  статус «частично».
- **Восстановление на боевом VPS (ACC-OBS-017).** `TestObserverBackupRestoreAccOBS017`
  выполняет `pg_dump`/`restore` в отдельную базу на тестовом PostgreSQL. Он
  проверяет сохранность cursors, snapshots, deliveries, ролей, grants и
  отсутствие дублей после повторного poll. Боевой VPS и production-контур не
  проверялись.
- **systemd и rollout.** Статические проверки unit, env example и Caddyfile
  есть в `tests/observer/deploy_test.go`. Установка unit, запуск службы под
  отдельным пользователем и production deploy не выполнялись.
- **OpenCode plugin, TUI, reviewer subagent, `task_review` pipeline.** Эти
  компоненты не входят в scope OBS-IMP-009. Критерии из раздела
  «Non-applicable» остаются открытыми.
- **Production rollout.** Ни один production-контур не изменялся.

## Результаты прогона

Команды из раздела «Команды проверки» выполнены 15.12.2026 на тестовом
PostgreSQL. Unit- и race-тесты прошли. Integration-прогон `make integration`
прошёл для baseline TaskMesh и observer. Observer race integration прошёл без
skip. Новые acceptance-тесты прошли с `-count=3`. `make build && make smoke`
прошёл. После прогонов временные базы и схема `observer` в `taskmesh`
отсутствуют.
