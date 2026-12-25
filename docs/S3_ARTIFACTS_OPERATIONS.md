# Эксплуатация S3-backend артефактов

Реализация: `internal/artifacts/s3.go`, миграция `00009_artifacts_storage_backend.sql`,
предложение: `docs/S3_ARTIFACTS_PROPOSAL.md`.

## Поддерживаемый профиль

- Провайдеры: AWS S3 и MinIO (generic SigV4). Прочие S3-совместимые провайдеры не обещаются.
- Prerequisite провайдера: strong read-after-write для вновь записанных объектов.
  Без него немедленная верификация после Put может видеть отсутствие объекта.
- Bucket приватный. Presigned URL не используются: доступ только через API.
- Версионирование bucket **выключено** (ключи immutable, объекты не перезаписываются).
  Если оператор включил версионирование, он настраивает lifecycle для noncurrent versions.
- Lifecycle оператора: abort incomplete multipart uploads (например, правило на 7 дней).
  Сервер политику bucket не выставляет.
- Шифрование: только провайдерское по умолчанию (SSE-S3 у провайдера). Customer-managed
  SSE-KMS ключи в v1 не поддерживаются и не конфигурируются.

## Конфигурация

Backend выбирается только в composition root сервера; service и transport о backend не знают.

| Переменная | Смысл |
|---|---|
| `TASKMESH_ARTIFACTS_BACKEND` | `filesystem` (default) или `s3` |
| `TASKMESH_ARTIFACTS_ROOT_DIR` | обязателен для `filesystem` |
| `TASKMESH_ARTIFACTS_S3_ENDPOINT` | HTTPS endpoint; `http://` только для loopback (локальный MinIO) |
| `TASKMESH_ARTIFACTS_S3_BUCKET` | bucket, обязателен при `s3` |
| `TASKMESH_ARTIFACTS_S3_REGION` | регион подписания, обязателен при `s3` |
| `TASKMESH_ARTIFACTS_S3_ACCESS_KEY_ID` / `..._SECRET_ACCESS_KEY` | env-only статические credentials |
| `TASKMESH_ARTIFACTS_S3_SESSION_TOKEN` | необязательный env-only временный токен |
| `TASKMESH_ARTIFACTS_S3_FORCE_PATH_STYLE` | `true` для MinIO и path-style endpoint |
| `TASKMESH_ARTIFACTS_S3_MULTIPART_THRESHOLD_BYTES` | default 16 MiB |
| `TASKMESH_ARTIFACTS_S3_PART_SIZE_BYTES` | default 8 MiB, минимум 5 MiB |
| `TASKMESH_ARTIFACTS_S3_CONCURRENCY` | default 4, диапазон 1..32 |

Лимит `TASKMESH_ARTIFACTS_MAX_ARTIFACT_BYTES` не меняется: multipart не обходит лимит.
Credentials читаются только из окружения процесса: `~/.aws`, shared config и metadata
service не используются, секреты не попадают в PostgreSQL, события, логи и manifest.

## Хранение и верификация

- Ключ объекта: `artifacts/v1/<первые 2 hex artifact_id>/<artifact_id>`; в
  `artifacts.storage_path` хранится ключ, в `artifacts.storage_backend` — `s3`.
- После Put объект всегда перечитывается полностью и сверяется SHA-256 с БД.
  Несовпадение удаляет объект и возвращает ошибку; Head одной проверки недостаточно.
- Метаданные объекта: `taskmesh-artifact-id`, `taskmesh-sha256` (для single Put),
  `taskmesh-state=staged`. Источник истины — PostgreSQL, не метаданные S3.

## Миграция и откат

Миграция выполняется при остановленном API (online dual-write нет):

```sh
taskmesh-admin artifacts migrate --from filesystem --to s3 --manifest /var/lib/taskmesh/migration.jsonl
taskmesh-admin artifacts migrate --from s3 --to filesystem --manifest /var/lib/taskmesh/rollback.jsonl
```

Перед запуском: backup PostgreSQL и artifact volume, проверка прав Put/Head/Get/Delete
на bucket. Идемпотентность: повтор находит уже записанный объект, проверяет его полным
чтением и повторяет только условное обновление строки. Исходный контент не удаляется:
откат — обратная миграция, удаление S3-объектов после rollback — отдельный ручной шаг.

## Retention

`taskmesh-admin maintenance staged` читает backend из той же конфигурации.
Для S3 применяются те же SQL-предикаты (только expired staged терминального run,
не review и не Git bundle), метаданные удаляются раньше объекта, orphan sweep
листит только `artifacts/v1/`, удаляет только объекты старше TTL без ссылки из БД
и повторно проверяет ссылку непосредственно перед удалением. Cleanup остаётся
best effort и не входит в корректность API.
