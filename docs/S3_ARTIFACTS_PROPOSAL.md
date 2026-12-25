# Предложение: S3-совместимый backend артефактов

**Статус:** архитектурное предложение, не изменяет baseline и не является разрешением на реализацию.  
**Область:** только content storage артефактов; PostgreSQL остаётся координатором ownership, lifecycle и идемпотентности.  
**Связанные требования:** `docs/SPEC.md` §25 `ART-001`–`ART-005`, §23 `SEC-005`–`SEC-007`, §24; `docs/DECISIONS.md` D3, D5, D7, D17.

## 1. Краткое решение

1. Добавить `S3Storage`, реализующий тот же сервисный контракт, что и
   `LocalStorage`. Выбор backend выполняется только в composition root по
   конфигурации; REST, MCP и domain/service layer не знают о S3.
2. Сохранить текущую модель: сначала создаётся физический объект и строка
   артефакта в состоянии `staged`, затем транзакция `Finalize` переводит строку
   в `finalized`. Никаких presigned URL и прямого доступа клиента к bucket.
3. Использовать ключ, детерминированный только `artifact_id`:
   `artifacts/v1/<первые-2-hex-символа-uuid>/<artifact_id>`.
   Имя файла, `run_id` и пользовательские строки в ключ не попадают.
4. В production использовать официальный AWS SDK for Go v2 с custom endpoint и
   `UsePathStyle` для MinIO-совместимых endpoint. Unit/integration tests без
   внешних зависимостей используют собственный минимальный `httptest` fake S3;
   настоящий MinIO является отдельным optional integration profile.
5. Миграцию выполнять отдельной административной процедурой с остановленным API
   (online dual-write не входит в это предложение). Сначала копировать и
   проверять объект, потом условно менять его storage reference в PostgreSQL.
   Исходный filesystem content не удалять до окончания окна rollback.

Это не меняет domain semantics: checksum из БД остаётся каноническим, artifact
становится читаемым только в `finalized`, ownership/fencing проверяются в
PostgreSQL, а ошибки после внешнего side effect трактуются как at-least-once.

## 2. Текущее состояние и filesystem-зависимости

### 2.1. Контракт и lifecycle

Сейчас `internal/artifacts/service.go:114-122` объявляет `Storage` с методами
`Put`, `Open` и `Remove`. Сигнатуры называют результат `path`, но для нового
backend это должен быть непрозрачный `storageRef`, а не обязательно POSIX path.

`LocalStorage` создаётся в `internal/artifacts/service.go:129-137`. Его
filesystem-политики:

- root создаётся через `os.MkdirAll` с mode `0750`;
- `Put` строит `filepath.Join(root, key)` (`:140-144`), создаёт временный
  `.upload-*` в целевом каталоге (`:146`), копирует bytes (`:150`), закрывает
  файл (`:156`) и публикует через `os.Rename` (`:160`);
- rename даёт атомарную публикацию в пределах одного filesystem, но код не
  вызывает `file.Sync()` и не fsync-ит родительский каталог. Поэтому текущая
  гарантия — не durable fsync commit, а атомарное имя после успешного close;
- `Open` — обычный `os.Open` (`:167-174`), `Remove` удаляет файл и пытается
  удалить пустой каталог (`:176-194`). Context явно не проверяется на этих
  filesystem calls;
- текущий ключ формируется как `run_id/artifact_id`
  (`internal/artifacts/service.go:944-947`). Идентификаторы UUID, поэтому в
  обычном пути нет пользовательского path traversal, но сам `LocalStorage`
  отдельно не проверяет допустимость `key`.

### 2.2. Транзакционная последовательность

`Create` сначала хэширует request во временный файл через `stageContent`
(`internal/artifacts/service.go:527-583`), затем резервирует idempotency key,
проверяет run ownership/fencing/quota и вызывает `Storage.Put` в
`internal/artifacts/service.go:425-461`. После успешной записи в storage в той
же транзакции вставляются metadata (`:798-817`), event и idempotency response.
Если вставка или event не удались, content удаляется; если commit завершился
неопределённо, content намеренно сохраняется (`:483-497`). Это допускает orphan,
который не должен нарушать correctness.

Таким образом, сейчас storage I/O выполняется при открытой DB-транзакции и
удерживает connection/lock. Это уже явно отмеченная реализационная уступка
`ART-002`; S3 не должен незаметно изменить порядок ownership checks или
idempotency. Первый S3 implementation сохраняет эту последовательность,
ограничивает network timeout и делает orphan cleanup. Вынос I/O из транзакции
потребует отдельного протокольного состояния `uploading`/reservation и здесь не
предлагается.

`Finalize` проверяет stored SHA-256 и active run, а затем меняет только metadata
state на `finalized` (`internal/artifacts/service.go:614-700`). `Get` разрешает
только project member и `finalized`, получает reference и открывает content
(`internal/artifacts/service.go:744-755`); authorization не делегируется S3.

### 2.3. Metadata и transport

В PostgreSQL `artifacts.storage_path` nullable и сейчас содержит filesystem path
(`migrations/00001_mvp_schema.sql:322-337`). Это поле не входит в public
`domain.Artifact`; `sha256`, `size`, `state`, `run_id` и `project_id` находятся в
БД и должны остаться источником истины.

REST принимает one-shot multipart и сейчас полностью читает `file` part в
memory (`internal/httpapi/handlers.go:1220-1338`), после чего вызывает `Create`
и `Finalize` (`:1340-1367`). MCP `artifact_put` декодирует base64, ограничивает
small artifact и вызывает тот же service (`internal/mcpserver/server.go:592-665`)
с пределом MCP; `artifact_get` читает через service (`:668-700`). S3 не должен
создавать отдельный protocol или обходить эти проверки.

### 2.4. Limits и multipart

Текущие defaults находятся в `internal/config/config.go:125-133`:
`MaxRequestBytes = 32 MiB`, `MaxArtifactBytes = 16 MiB`, `MaxRunBytes = 64 MiB`,
`MaxProjectBytes = 1 GiB`, `StagedTTL = 24h`. Service-level defaults и MCP limit
находятся в `internal/artifacts/service.go:30-77`.

Поэтому S3 multipart не является способом обойти лимит: effective limit
остаётся `MaxArtifactBytes` (и MCP `MaxSmallArtifactBytes`). В default deployment
multipart может использоваться только как способ передать объект внутри
разрешённых 16 MiB; для больших объектов он станет существенным после явного
увеличения `MaxArtifactBytes` и соответствующего request/transport limit.

### 2.5. Retention

`internal/maintenance/maintenance.go:1-22` устанавливает важный инвариант:
maintenance не участвует в correctness API. Выбор кандидатов
(`:135-152`) оставляет staged content активного run, даже с истёкшей lease,
оставляет review и Git bundle references; `FOR UPDATE SKIP LOCKED`, удаление
metadata и последующее удаление content реализованы в `:168-253`.

Текущая реализация дополнительно сканирует local root и удаляет только
проверенные orphan shapes (`internal/maintenance/maintenance.go:387-536`),
не доверяя symlink и неподходящему path. CLI читает только root и TTL из env
(`cmd/taskmesh-admin/main.go:546-620`). Для S3 эти path-walk assumptions нельзя
сохранить буквально; ниже описан backend-neutral вариант с теми же SQL
предикатами и консервативным object listing.

## 3. Целевой storage contract

### 3.1. Непрозрачная ссылка

Переименовать понятие `path` в документации и будущих сигнатурах в
`storageRef`. Внутри PostgreSQL на переходном этапе можно оставить колонку
`storage_path`, но трактовать её как opaque reference:

- filesystem: прежний абсолютный path, чтобы существующие деплои и backup
  продолжили работать без миграции;
- S3: `s3://<bucket>/<key>` либо эквивалентный versioned ref с однозначным
  разбором backend и key. Bucket в ref позволяет безопасно обнаружить ошибку
  конфигурации вместо чтения другого bucket. Secret в ref не содержится;
- новый S3 object key всегда строится из `artifact_id`, а не принимается от
  клиента.

Для долгосрочного schema cleanup допустима миграция `storage_path` в
`storage_ref`; это не является условием первой S3 реализации. Если будет
добавлен `storage_backend`, он должен быть immutable для artifact и проверяться
вместе с ref. Нельзя полагаться на одну глобальную конфигурацию при наличии
смешанных refs во время миграции.

Рекомендуемый расширенный внутренний контракт:

```text
Put(ctx, key, content, expected) -> StoredObject{Ref, Size, SHA256}
Open(ctx, ref) -> ReadCloser
Remove(ctx, ref) -> error
Head/Verify(ctx, ref, expected) -> error
```

`expected` включает `size` и SHA-256, вычисленные TaskMesh. Если сохранится
точная текущая сигнатура `Put`, адаптер всё равно обязан проверить returned
size, а service — сравнить его с staged size; добавление `StoredObject` делает
проверку явной. `Head/Verify` нужен для migration и optional post-Put check, но
не заменяет checksum из БД.

### 3.2. Обязательные семантики

- `Put` публикует ровно один immutable object по ключу и не делает overwrite
  существующего непустого object без явного доказательства, что это тот же
  artifact. UUID key делает collision практически невозможной; adapter должен
  использовать conditional create, где provider это поддерживает.
- Для local backend атомарность означает temp file + rename. `fsync` не
  добавляется автоматически этим proposal: изменение durability политики —
  отдельное решение.
- Для S3 атомарность означает, что неполный single PUT не становится видимым
  как готовый object, а multipart object становится видимым после
  `CompleteMultipartUpload`. Незавершённый multipart upload обязан быть
  `AbortMultipartUpload` на ошибке и иметь lifecycle cleanup policy.
- Ни `Put`, ни `Open`, ни `Remove` не должны читать credentials из request,
  metadata или PostgreSQL. Context cancellation и bounded retry/backoff
  обязательны; retry не должен менять key или создавать второй artifact.
- После `Put` metadata может быть откатана, оставив orphan. После DB commit
  нельзя считать исчезновение object нормальным: download возвращает storage
  error, а backup/restore verifier и repair procedure обнаруживают нарушение.

### 3.3. Ownership, checksum и состояния

Сервис продолжает вычислять SHA-256 над входным content независимо от client
claim. Перед `Put` он имеет staged size/SHA; после `Put` проверяет size и
adapter-reported checksum/metadata. На provider, который не возвращает
проверяемый SHA-256, adapter вычисляет digest по отправляемому потоку и пишет
его в non-secret object metadata, затем сверяет `Head` size и metadata. При
расхождении объект удаляется, DB mutation не выполняется, возвращается
`artifact_checksum_mismatch`/storage error.

`storageRef` записывается только после успешного `Put`. Строка `artifacts`
остаётся `staged` до `Finalize`; staged object не выдаётся через `Get`, даже
если S3 уже его видит. `Finalize` сохраняет текущий active-run/fencing check и
меняет state только в PostgreSQL. Finalized content и metadata immutable.

Идемпотентный replay выполняется до новых ownership checks как сейчас:
повторный request key возвращает тот же artifact и не вызывает новый Put.
Если commit outcome неизвестен, повторный Put не должен быть необходим; service
сначала читает idempotency record и существующий metadata/ref. Если metadata
commit не произошёл, orphan можно удалить позже.

## 4. S3 backend

### 4.1. Клиент и dependency policy

Production adapter предлагается строить на `github.com/aws/aws-sdk-go-v2` и
S3 service module, а не на MinIO-specific client. SDK документирует custom
`BaseEndpoint` и `UsePathStyle`; последний нужен для MinIO-compatible endpoint,
которые не поддерживают virtual-hosted bucket addressing. Transfer manager SDK
поддерживает multipart upload с настраиваемыми part size/concurrency.

Причины выбора:

- официальный provider-neutral AWS S3 API и широкий набор compatible
  implementations;
- стандартные request signing, retry, context и multipart primitives вместо
  самописной SigV4 реализации;
- MinIO остаётся тестовым/операционным S3 server, а не обязательной runtime
  библиотекой.

Риск: SDK добавит несколько модулей и увеличит dependency graph; версии надо
фиксировать, проверять `go mod`/license policy и отдельно тестировать
S3-compatible deviations. AWS SDK for Go v2 распространяется под Apache-2.0;
его транзитивные зависимости должны пройти обычную проверку лицензий и
security advisories. Нельзя использовать MinIO SDK только ради fake server:
это добавило бы крупную production/test dependency и спрятало бы реальные HTTP
контракты за клиентом. Если в будущем SDK окажется несовместим с требуемым
provider, альтернативой является MinIO Go client (также Apache-2.0), но это
отдельный ADR, не default.

### 4.2. Object key и metadata

Bucket задаётся конфигурацией; fixed key prefix — `artifacts/v1/`. Для UUID без
дефисов берутся первые два hex-символа для равномерного namespace:

```text
bucket: <TASKMESH_ARTIFACTS_S3_BUCKET>
key:    artifacts/v1/<artifact_id[0:2]>/<artifact_id>
ref:    s3://<bucket>/artifacts/v1/<artifact_id[0:2]>/<artifact_id>
```

Пример выше иллюстративен; реальный UUID должен быть canonicalized и validated
до построения key. `name`, media type, run ID и checksum не являются частью
key. Не нужно использовать checksum как key: content identity в TaskMesh — это
identity artifact, а не deduplication across artifacts.

Рекомендуемые object metadata:

| Metadata | Значение | Источник истины |
|---|---|---|
| `Content-Length` | размер bytes | БД после проверки |
| `Content-Type` | `artifact.media_type` | БД/public metadata |
| `x-amz-meta-taskmesh-artifact-id` | UUID | БД/ключ |
| `x-amz-meta-taskmesh-sha256` | lowercase SHA-256 | `artifacts.sha256` |
| `x-amz-meta-taskmesh-state` | `staged` на Put, optional | БД state, но не замена ему |

S3 user metadata полезна для диагностики и migration, но не является
источником ownership или lifecycle. Не записывать туда task instructions,
credentials, bearer token или иное свободное содержимое.

### 4.3. Multipart и лимиты

Adapter использует single `PutObject` для небольших content и multipart upload
для content выше внутреннего threshold. Предлагаемые стартовые значения:

- threshold `16 MiB` или меньше effective `MaxArtifactBytes`;
- part size `8 MiB`, но не ниже provider minimum `5 MiB` (последняя part может
  быть меньше);
- concurrency ограничена небольшой конфигурацией adapter, например `4`, и
  не учитывается как новый domain quota;
- максимум `10,000` parts; если effective limit/part size превышает это,
  upload отклоняется до начала или part size увеличивается;
- при ошибке все known multipart upload IDs abort; периодический bucket
  lifecycle для abandoned multipart uploads — дополнительная защита, не
  correctness mechanism.

Multipart никогда не изменяет `MaxArtifactBytes`, per-Run/per-project quota,
request key, ownership или fencing. REST должен перестать заранее делать
`io.ReadAll` всего file part, если нужен streaming benefit: текущий код
`internal/httpapi/handlers.go:1297-1317` ограничивает memory benefit S3. Это
отдельное изменение transport parsing к тому же service API; MCP small
base64-путь оставляется без изменений.

### 4.4. Read и delete

`Open` вызывает authenticated server-side `GetObject` по ref после обычной
project access и finalized проверки. API копирует response stream клиенту,
как сейчас `internal/httpapi/handlers.go:1386-1407`; S3 URL клиенту не выдаётся.
Range requests, caching и redirect не вводятся данным proposal.

`Remove` должен быть idempotent: отсутствие object считается успехом после
проверки, что ref относится к настроенному bucket/prefix. При versioned bucket
обычный delete marker не обязательно освобождает старые versions; поэтому для
MVP bucket versioning либо отключён, либо оператор обязан настроить lifecycle
для noncurrent versions и учитывать это в capacity/retention документации.

## 5. Конфигурация

### 5.1. Новые переменные

Имена следуют существующему `TASKMESH_` loader
(`internal/config/config.go:146-263`). Default backend остаётся filesystem, и
если S3 variables не заданы, существующая конфигурация и deployment не меняются.

| Переменная | Тип / default | Требование |
|---|---|---|
| `TASKMESH_ARTIFACTS_BACKEND` | `filesystem` | `filesystem` или `s3`; неизвестное значение — startup error |
| `TASKMESH_ARTIFACTS_ROOT_DIR` | `/var/lib/taskmesh/artifacts` | Обязателен для `filesystem`; сохраняет текущую семантику |
| `TASKMESH_ARTIFACTS_S3_ENDPOINT` | без default | HTTPS endpoint; для local MinIO допустим `http://` только в явно test/dev profile |
| `TASKMESH_ARTIFACTS_S3_BUCKET` | без default | bucket name; обязателен при `s3` |
| `TASKMESH_ARTIFACTS_S3_REGION` | без default | region; обязателен при `s3`, если provider не документирует специальное значение |
| `TASKMESH_ARTIFACTS_S3_ACCESS_KEY_ID` | без default | env-only credential; обязателен при static credentials |
| `TASKMESH_ARTIFACTS_S3_SECRET_ACCESS_KEY` | без default | env-only secret; не печатать и не сохранять |
| `TASKMESH_ARTIFACTS_S3_SESSION_TOKEN` | unset | optional env-only temporary credential |
| `TASKMESH_ARTIFACTS_S3_FORCE_PATH_STYLE` | `false` | `true` для MinIO и других path-style-compatible endpoints |
| `TASKMESH_ARTIFACTS_S3_MULTIPART_THRESHOLD_BYTES` | `16 MiB` | positive; clamped/validated against artifact limit |
| `TASKMESH_ARTIFACTS_S3_PART_SIZE_BYTES` | `8 MiB` | не менее provider minimum и даёт не более 10,000 parts |
| `TASKMESH_ARTIFACTS_S3_CONCURRENCY` | `4` | positive, bounded; не domain quota |

Access/secret/session token — единственный поддержанный credential source в
первой версии: не читать `~/.aws`, shared config, metadata service или secret
из DB. Это делает deployment явным и выполняет требование env-only. Endpoint,
bucket и region не являются секретами, но их значения не должны попадать в
request payload или audit events.

Существующие limits (`ARTIFACTS_MAX_REQUEST_BYTES`,
`ARTIFACTS_MAX_ARTIFACT_BYTES`, `ARTIFACTS_MAX_RUN_BYTES`,
`ARTIFACTS_MAX_PROJECT_BYTES`, `ARTIFACTS_MAX_DOWNLOAD_BYTES`,
`ARTIFACTS_STAGED_TTL`) не меняются и применяются к обоим backend.

### 5.2. Validation и composition root

`ArtifactConfig` расширяется backend/S3 полями; `Default()` по-прежнему выбирает
filesystem. `LoadFrom` использует существующие typed helpers для string, bool и
int64. `Validate` требует S3 endpoint/bucket/region/credentials только когда
backend `s3`; filesystem root проверяется только для filesystem. Secrets не
включать в `error.Error()` или structured config dump.

`cmd/taskmesh-server/main.go:75-97` сейчас безусловно создаёт
`NewLocalStorage`. Целевой composition root делает `NewConfiguredStorage(cfg)`
и передаёт результат в прежний `artifacts.NewService`; transports и service
constructor не получают S3 options.

`taskmesh-admin maintenance staged` (`cmd/taskmesh-admin/main.go:600-620`)
должен читать backend и S3 settings тем же `config.LoadFrom`, а не только root.
Для filesystem нужен root, для S3 — bucket/client. Пустой или неправильно
сконфигурированный backend должен завершать команду до удаления metadata.

## 6. Retention и staged cleanup без нарушения инвариантов

### 6.1. Общая последовательность

Сохранить SQL-предикаты и порядок, а filesystem-specific deletion заменить
вызовом storage:

1. выбрать только expired `staged` rows, `run.status <> active`, task не в
   `review`, без `run_git_results.bundle_artifact_id`;
2. взять row lock и повторить все проверки перед удалением;
3. удалить metadata в PostgreSQL и commit;
4. после commit вызвать `Storage.Remove(storageRef)`;
5. ошибка удаления оставляет orphan, который будет повторно обнаружен; она не
   возвращает artifact row и не блокирует claim/takeover/recovery.

Это сохраняет важное правило текущего maintenance (`maintenance.go:168-253`):
не оставлять видимую metadata без content, не использовать истёкшую lease как
признак dead run и не писать audit events.

### 6.2. Orphan cleanup

Для filesystem оставить безопасный local scanner: он продолжает проверять root,
symlink, expected `run_id/artifact_id` shape и DB reference. Для S3 добавить
`List`/`Sweep` capability у backend или отдельный backend-specific orphan
scanner:

- list только `artifacts/v1/` с pagination, без доверия к user metadata;
- рассматривать только objects старше `StagedTTL` (LastModified — safety
  bound, не ownership signal);
- разобрать UUID из canonical key; invalid key никогда не удалять автоматически;
- перед delete сделать DB query по artifact ID и storage ref. Если row есть
  (включая `finalized`, `active` staged и review), сохранить object;
- повторить DB reference check непосредственно перед delete; delete только
  idempotent `Remove`;
- objects младше TTL, multipart uploads и objects с невозможным UUID оставить
  для lifecycle/manual inspection.

Listing может быть eventual или неполным у compatible provider, поэтому orphan
cleanup — best effort и не prerequisite API correctness. S3 lifecycle для
abandoned multipart uploads допускается как дополнительный cost control, но не
может удалить staged object по одному TTL без тех же ownership/review/reference
ограничений. В dry-run статистика должна явно различать `metadata_deleted`,
`objects_removed`, `orphans_removed` и `skipped`; отсутствие S3 list permission
ошибочно сообщается и не удаляет metadata.

## 7. Миграция существующих артефактов

### 7.1. Preconditions

Рекомендуемая команда: `taskmesh-admin artifacts migrate` с явными
`--from filesystem --to s3` (и обратным `--from s3 --to filesystem`). Это
отдельная операция, не часть server startup и не автоматическая migration.

Перед запуском:

- сделать backup PostgreSQL и artifact volume;
- проверить destination bucket/prefix и permissions на Put/Head/Get/Delete;
- остановить API и staged maintenance либо перевести API в режим, в котором
  новые artifact mutations запрещены. Online migration без dual-write здесь не
  обещается;
- сохранить manifest с artifact ID, source ref, destination ref, size и
  expected SHA-256; manifest не содержит content или credentials;
- migration process получает те же env-only credentials, но не пишет их в
  manifest, DB, logs или errors.

### 7.2. Алгоритм filesystem → S3

Для каждого `artifacts` row, включая `staged` и `finalized`:

1. В транзакции/consistent snapshot получить `id`, `storage_path`, `size`,
   `sha256`, `state`, `run_id`. Не доверять path как command input: проверить,
   что он canonical regular file под configured root и совпадает с ожидаемой
   `root/run_id/artifact_id` схемой.
2. Открыть source поток, вычислить SHA-256 и size; отказать при любом
   mismatch с БД до upload.
3. Вычислить canonical S3 key из `artifact_id`. Если destination object уже
   есть, сделать `Head` и проверить size, artifact ID metadata и SHA-256;
   matching object переиспользовать, mismatching object не overwrite без
   explicit repair flag.
4. Иначе выполнить Put/multipart с expected size/SHA, затем Head/Verify и,
   при необходимости, sampled/full Get для независимой проверки.
5. В короткой DB-транзакции условно обновить только storage ref:
   `WHERE id = $id AND storage_path = $oldRef AND sha256 = $sha AND size = $size`.
   Не менять state, ownership, events, idempotency records или public artifact
   metadata.
6. Записать manifest result. Повтор запуска увидит matching destination и
   повторит только условный DB update; повторный upload не нужен.

Если процесс остановился после шага 4, следующий запуск найдёт и проверит
object. Если остановился после шага 5, исходный local content всё ещё доступен
для rollback. После обработки всех rows выполнить full verification: count,
refs, sizes, SHA-256 samples (для миграции с повышенным assurance — полный
SHA-256 каждого объекта), отсутствие DB refs на старый backend.

### 7.3. Откат

Не удалять source filesystem до operator acceptance и backup verification.
Для rollback остановить API, выполнить обратную миграцию S3 → filesystem тем же
алгоритмом и условно заменить S3 ref на validated local ref. Если старые local
файлы сохранены, достаточно проверить их; если они удалены, восстановить из
backup или скачать S3 object во временный local file, проверить SHA-256, затем
атомарно rename в canonical path. После переключения выполнить GET/HEAD и
full reference check. Удаление S3 objects — отдельный ручной шаг после окна
rollback, не часть условного ref update.

### 7.4. Failure policy

Одна ошибка source read, checksum, permission, destination Head/Put или DB
conditional update останавливает только item (режим `--continue` должен быть
явным) и делает итог non-zero. Никогда не менять ref на основании одного
успешного Put без проверки. Partial migration — валидное промежуточное
состояние только при остановленном API; manifest и повторный запуск должны
доводить её идемпотентно. Автоматический rollback после частичного failure не
удаляет проверенные objects.

## 8. План изменений по файлам

Этот раздел — план, а не выполненные изменения.

| Файл/область | План |
|---|---|
| `internal/artifacts/service.go` | Переименовать path concept в opaque ref; расширить storage contract expected integrity/optional `Head`; добавить S3 key builder; сохранить lifecycle, ownership, fencing и idempotency |
| `internal/artifacts/s3.go` | AWS SDK v2 adapter, endpoint/path-style, single/multipart Put, Open, idempotent Remove, Head/Verify и context/retry policy |
| `internal/config/config.go` | backend/S3 env fields, defaults, typed parsing и conditional validation; secrets не выводить |
| `cmd/taskmesh-server/main.go` | factory `filesystem`/`s3`; не менять service/transports |
| `internal/httpapi/handlers.go` | отдельный follow-up для streaming multipart, чтобы `io.ReadAll` не лишал больших S3 uploads memory benefit |
| `internal/maintenance/maintenance.go` | storage-aware deletion и optional paginated S3 orphan sweep; сохранить SQL safety predicates, dry-run и no-event behavior |
| `cmd/taskmesh-admin/main.go` | backend-aware staged maintenance и `artifacts migrate` command |
| `internal/store/postgres` / migration | предпочтительно оставить `storage_path` как opaque transition ref; отдельная migration на `storage_ref`/`storage_backend` только если mixed backend или schema clarity потребует этого |
| `internal/artifacts/*_test.go` | fake S3 contract, lifecycle, checksum, retries, cleanup and migration tests |
| `internal/config/config_test.go` | defaults, conditional validation, bool/int parsing, no secret in errors |
| `internal/maintenance/*_test.go` | backend-neutral retention matrix and S3 orphan safety |
| `cmd/taskmesh-admin/*_test.go` | migration dry-run, idempotent rerun, rollback/error exit |
| `go.mod`/`go.sum` | pinned AWS SDK v2 modules after license/security review; no MinIO SDK for unit fake |
| deployment/operations docs | only after implementation decision: env wiring, private bucket policy, lifecycle and backup/restore procedure |

## 9. Тест-план

### 9.1. Fake S3 без внешней зависимости

Сделать package-local `httptest.Server`, реализующий только используемый
минимальный REST subset: `PUT Object`, `HEAD`, `GET`, `DELETE`, multipart
`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `Abort` и
paginated `ListObjectsV2`. Server должен уметь fault injection: delayed response,
5xx, lost response после сохранения, checksum/size mismatch, missing object,
permission denial и неполный multipart.

Причина fake вместо MinIO SDK/server в unit tests: он не добавляет runtime или
test dependency, фиксирует именно HTTP/SigV4 contract, быстро работает в CI и
позволяет детерминированно воспроизводить ambiguous commit и retry races. Fake
не обязан имитировать всю eventual consistency S3; для этого нужны отдельные
contract tests.

### 9.2. Storage/service unit и PostgreSQL integration

На реальном PostgreSQL повторить существующую матрицу
`internal/artifacts/service_test.go` и integration tests:

- Put/Open/Remove, key layout, path-style endpoint, context cancellation;
- staged object не доступен, finalized доступен, finalized immutable;
- SHA mismatch до metadata visibility удаляет object и не создаёт finalized
  artifact;
- object size/checksum mismatch от fake S3 отклоняется;
- ownership, project authorization, fencing и takeover races;
- same request key concurrent create/replay создаёт один object/row/event;
- lost response после Put/DB commit при retry возвращает прежний artifact;
- DB rollback оставляет только безопасный orphan, не ломает retry semantics;
- quotas и existing REST/MCP profiles остаются одинаковыми для local/S3.

Все concurrency assertions, claim/takeover и run mutations проверять на real
PostgreSQL, не только mocks, в соответствии с `AGENTS.md`.

### 9.3. Retention и migration

- staged candidate: terminal run удаляется; active run (включая expired
  lease), review task и Git-referenced artifact сохраняются;
- metadata delete commit + S3 Remove failure оставляет orphan, следующий sweep
  его находит; повторный Remove идемпотентен;
- S3 list pagination, invalid key, recent object, referenced object,
  finalized object и missing object проверяются консервативно;
- dry-run не меняет DB/object и показывает корректную статистику;
- migration копирует staged и finalized rows, проверяет полный SHA/size,
  повторяется без второго object, возобновляется после каждого fault point;
- crash между Put и DB update и crash после DB update;
- rollback S3 → filesystem оставляет domain state/events/idempotency без
  изменений и не удаляет source преждевременно;
- backup/restore проверяет DB refs, object existence и SHA-256 samples/full
  verification, как требует `ART-005`.

### 9.4. Local MinIO integration

Добавить optional CI/manual profile, запускающий pinned MinIO container,
создающий private bucket и тестирующий `FORCE_PATH_STYLE=true`, multipart,
HEAD/GET/DELETE и migration. Отсутствие Docker/MinIO не должно делать обычные
unit tests недоступными. MinIO integration не заменяет fake и не является
доказательством совместимости со всеми S3 providers.

## 10. Безопасность

- Presigned URLs **запрещены в MVP**. API всегда проксирует upload/download и
  применяет текущую bearer auth, project membership, finalized check, limits и
  rate limits. Это сохраняет единый authorization result для REST/MCP и не
  выдаёт клиенту bucket topology или временный capability URL.
- Bucket MUST быть private; public-read policy, anonymous List и client direct
  credentials запрещены. S3 credentials находятся только в environment
  процесса server/admin/migration. Они не хранятся в PostgreSQL, artifacts,
  events, idempotency responses, migration manifest, logs или errors.
- S3 endpoint для production — TLS; custom CA/proxy и insecure HTTP — только
  явно ограниченный test/dev setup. Path-style — конфигурационная transport
  опция, не security boundary.
- Ошибки не должны содержать `Authorization`, access key, secret, session token,
  signed query string, raw object content или полные provider request headers.
  Bucket/key могут присутствовать в internal diagnostic только после redaction
  policy; public error сообщает стабильный domain/storage code.
- Object metadata не является auth. Любые ownership, state и checksum
  decisions принимаются по PostgreSQL и server-computed digest. S3 availability
  или transport connection не являются доказательством живости harness.
- Для migration и maintenance использовать отдельную operator identity с
  минимальными bucket permissions; server не должен иметь `ListBucket`, если
  orphan sweep вынесен в admin identity. Если server всё же выполняет sweep,
  permission и audit должны быть явно ограничены.

## 11. Риски и ограничения

| Риск | Последствие | Митигирование |
|---|---|---|
| Нет транзакции между PostgreSQL и S3 | orphan после DB rollback или missing object после редкого provider failure | idempotent key, post-Put verify, orphan sweep, backup/restore verifier; не обещать exactly-once |
| S3-compatible provider отличается от AWS | signature, path-style, checksum или multipart failure | fake contract, optional MinIO, provider matrix и явный supported profile |
| S3 latency удерживает DB connection | ниже pool capacity и долгие run mutations | bounded timeout; первый implementation сохраняет semantics, дальнейший two-phase upload требует отдельного ADR |
| Текущий REST буферизует multipart | memory use не уменьшается при S3 | отдельный streaming transport change; limits остаются |
| Eventual/incomplete ListObjects | orphan может удалиться позже или остаться | cleanup best effort, TTL, no correctness dependency, conservative DB recheck |
| Versioned bucket сохраняет deleted versions | cost/retention surprise | disable versioning или lifecycle для noncurrent versions, monitor capacity |
| Credentials env-only видны operator/process tooling | operational exposure | permissions на env file, no dumps/logs, short-lived session token где возможно |
| Смена bucket/config без ref migration | downloads fail или читается неверный bucket | bucket in opaque ref, startup validation, explicit migration/rollback |
| `storage_path` исторически абсолютный path | mixed backend ambiguity | остановленный cutover, immutable backend ref, conditional updates, optional schema cleanup |
| Multipart abandoned uploads | storage cost | Abort on errors plus provider lifecycle rule; not API correctness |
| Full SHA on migration is expensive | long maintenance window | resumable manifest, bounded concurrency, operator-selected full/sample verification |
| SDK dependency graph grows | upgrades/licensing/security work | pin versions, review Apache-2.0/transitive licenses, fake without SDK in unit tests |

## 12. Открытые вопросы

1. Нужна ли в первой реализации отдельная `storage_backend` колонка вместо
   opaque `storage_path`, чтобы поддерживать mixed refs во время rolling
   deployment, или достаточно downtime cutover?
2. Какой конкретный S3 provider входит в supported compatibility matrix кроме
   AWS и MinIO (например, Ceph/Wasabi/другой VPS object store), и какие у него
   требования к region/checksum/path-style?
3. Должен ли `ARTIFACTS_MAX_ARTIFACT_BYTES` быть увеличен одновременно с S3,
   или S3 backend на старом 16 MiB limit нужен только как shared storage?
4. Нужен ли streaming REST parser в том же change set, либо его следует
   принимать отдельным transport proposal?
5. Какой operator policy выбрать для bucket versioning, SSE-S3/SSE-KMS,
   lifecycle abandoned multipart и noncurrent versions?
6. Какой SLA/retention для orphan objects нужен и нужен ли отдельный
   `taskmesh-admin artifacts sweep` вместо расширения `maintenance staged`?
7. Должен ли migration verifier всегда читать полный object после S3 Put или
   достаточно SDK/provider checksum + `Head` metadata, оставив полный check для
   `--verify=full`?
8. Разрешать ли eventual provider без strong read-after-write guarantee, если
   `Put` response и immediate `Head` иногда расходятся? По умолчанию proposal
   предполагает provider profile с read-after-write для newly written object.
9. Нужна ли server-side encryption customer-managed key configuration? Если да,
   key reference должен быть environment-only и не должен появиться в DB/API.
