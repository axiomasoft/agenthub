# AgentHub

**AgentHub** — высокоизолированный мультипровайдерный шлюз и оркестратор агентных CLI-задач на Rust + PostgreSQL 17.
Сервер запускает официальные CLI-агенты (**Grok**, **Codex**, **Antigravity / agy**, **Claude**, **Gemini**) и HTTP fallback-модели внутри изолированных `bubblewrap`-песочниц (`bwrap`), маршрутизирует запросы по квотным окнам (5h/7d PAMWS) с fencing-арендами профилей и предоставляет OpenAI-совместимый API, анализ документов (`xlsx`/`xls`/`xlsb`/`gge`/`xml`/`pdf`), MCP-сервер, вебхуки и автоматическую очистку артефактов.

---

## Возможности

- **Мультипровайдерный CLI-пул и HTTP-резерв**:
  - `grok` (Grok Build CLI, `-p ... --output-format json`, Device Code OAuth)
  - `codex` (Codex CLI `exec` и warm `app-server`, Device Code + Loopback Relay OAuth)
  - `agy` (Antigravity CLI `-p ... --output-format json` и warm `stream-json`, PTY Code-Paste OAuth)
  - `claude` (Claude Code CLI)
  - `gemini` (Gemini CLI, PTY Code-Paste OAuth)
  - Платные HTTP-аккаунты `openai`, `gemini` и `openai_compatible` через каталог. Для статических резервных маршрутов используется `[http_pricing]`.
- **Декларативная конфигурация через TOML**:
  - Клиенты API (`[[api_clients]]`) и аккаунты провайдеров (`[[accounts]]`) описываются прямо в конфиге и идемпотентно синхронизируются при старте сервера (`status`, `profile_dir` и `auth_generation` существующих аккаунтов сохраняются).
- **Прозрачная headless-авторизация через CLI (`agenthub-server auth login`)**:
  - Работает без веб-интерфейса (локально или через `docker compose exec -it ...`), учитывая особенности каждого провайдера (`device_code`, `loopback_relay`, `pty_code_paste`), выдаёт ссылку и при необходимости принимает код или callback URL из терминала.
- **Изоляция и безопасность**:
  - Отдельный `IngestWorker` без сети (`--unshare-net`) для разбора загружаемых файлов, Excel/XML-ограничений и создания immutable snapshot.
  - Профили `DocRead` (строго RO `/workspace`, без `/scratch`) и `WorkspaceCompute` (квотированный `/scratch` tmpfs, `/workspace` RO).
  - Наличие песочницы проверяется при старте (`StartupPreflight`) и отражается в `/readyz`.
- **Автоматическая очистка мусора (Post-Job GC & Retention)**:
  - По умолчанию (`cleanup_after_job_completion = true`) сразу после завершения задачи удаляются `uploads/<job_id>` и `snapshots/<job_id>`, для диалоговых задач с успешным результатом входные файлы сохраняются для следующего хода до истечения TTL. Результат остаётся доступным через `GET /v1/jobs/{id}/result` до истечения `results_ttl_hours`.
  - Фоновый воркер и ручной endpoint `POST /admin/api/maintenance/cleanup` очищают просроченные `/v1/files`, осиротевшие каталоги `runtime/`, старые результаты, доставленные вебхуки и метаданные задач.

---

## Архитектура workspace

| Крейт / Каталог | Назначение |
| --- | --- |
| `crates/agenthub-core` | Доменные модели, `PresetCompiler`, `EligibilityMatrix`, планировщик квот `pamws`, конфиги |
| `crates/agenthub-db` | PostgreSQL 17 миграции (`migrations/`), `account_leases` с fencing generation, `jobs`, `outbox`, `retention` |
| `crates/agenthub-sandbox` | Сборщик argv `bwrap`, `StartupPreflight`, cgroup v2 / process-group управление |
| `crates/agenthub-runners` | Адаптеры провайдеров (`agy`, `codex`, `grok`, `claude`, `gemini`), `WarmWorkerRegistry`, repair-цикл и `Orchestrator` |
| `crates/agenthub-auth` | Headless OAuth-менеджер (`device_code`, `loopback_relay`, `pty_code_paste`), OSC-фильтр, `secret_ref` |
| `crates/agenthub-ingest` | Изолированный `ingest-worker`, ZIP-профили, реестр нормализаторов и `ExternalCommandValidator` |
| `crates/agenthub-pack-document-analysis` | Нормализаторы `.xlsx`/`.xls`/`.xlsb`/`.xml`/PDF и опциональный `docling-ocr` hook |
| `crates/agenthub-doc-kit` | Автономный CLI/библиотека для извлечения координат Excel/PDF и reference-бандлов |
| `crates/agenthub-server` | Axum HTTP-сервер, маршруты `/v1/*`, `/mcp`, `/admin/*`, `cli_admin` и `lifecycle` |
| `deploy/` | `Dockerfile`, production `docker-compose.yml` (Nginx + mTLS), `nginx.compose.conf`, `agenthub.service`, `docling-ocr` |

Подробное описание архитектуры находится в [ARCHITECTURE.md](ARCHITECTURE.md).

---

### Сборки и пресеты

`docker build -f deploy/Dockerfile --target runtime-core .` собирает сервер без дополнительных пакетов. Для такого запуска используйте `config/agenthub.example.toml` и установите в `seed_presets_dir` только `config/seed_presets/code-architect.toml`. Каталог `skills_root_dir` можно оставить пустым.

По умолчанию Docker собирает `runtime-document-analysis`. Образ добавляет к базовой конфигурации `packs/document-analysis/agenthub.toml`, устанавливает инструменты пакета, его навыки и второй пресет `structured-document-extractor.toml`. В локальном Compose тот же пакет объявлен в `config/agenthub.docker.toml`, поскольку этот файл заменяет конфигурацию образа.

При установке на хосте с пакетом используйте `scripts/install-pack-document-analysis.sh`, добавьте секцию из `packs/document-analysis/agenthub.toml` в конфигурацию один раз и установите оба пресета. При нестандартном префиксе скорректируйте `mount_dir`. Сервер проверяет все TOML-файлы в `seed_presets_dir` при запуске. Пресет с необъявленным пакетом или отсутствующим навыком блокирует запуск.

## Быстрый старт в Docker

### 1. Подготовка секретов и CLI-комплектов

```bash
cp deploy/.env.example .env
# При необходимости отредактируйте пароли и токены в .env
```

Соберите RO-комплекты локально установленных CLI (`agy`, `codex`, `grok`, `claude`, `gemini`) в `./cli-bundles`:

```bash
./scripts/prepare-cli-bundles.sh
```

> Если какие-то CLI ещё не установлены, можно временно отключить их (`enabled = false`) в `config/agenthub.docker.toml` или создать пустой каталог `./cli-bundles` — сервер всё равно запустится (готовые маршруты отобразятся в `/readyz`).

### 2. Настройка клиентов и аккаунтов в конфиге

Отредактируйте `config/agenthub.docker.toml` (или укажите свой файл через `AGENTHUB_CONFIG_FILE`):

```toml
[[api_clients]]
key_id = "local-dev"
secret_ref = "env:AGENTHUB_DEFAULT_CLIENT_SECRET"
label = "Local Developer Client"
max_concurrent_jobs = 8
max_cost_usd_per_job = "5.00"
allow_external_egress = true

[[accounts]]
email_label = "grok-main@example.com"
provider = "grok"
contract_tier = "personal_subscription"
owner_client_key_id = "local-dev"
quota_scope_id = "grok-main"

[[accounts]]
email_label = "codex-main@example.com"
provider = "codex"
contract_tier = "personal_subscription"
owner_client_key_id = "local-dev"
quota_scope_id = "codex-main"

[[accounts]]
email_label = "agy-main@example.com"
provider = "agy"
contract_tier = "personal_subscription"
owner_client_key_id = "local-dev"
quota_scope_id = "agy-main"
```

### 3. Запуск контейнеров

```bash
docker compose up -d --build
```

Проверка готовности:

```bash
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/readyz | jq
```

Для production-контура с Nginx + mTLS и изолированным `docling-ocr` используйте `deploy/docker-compose.yml` (см. комментарии внутри файла).

### Нативный хостовый режим (`host`)

Для локального запуска с хостовыми CLI (`agy` и др.) используется `config/agenthub.host.toml`:

- При `bind_addr = "0.0.0.0:8095"` укажите в контейнере клиента адрес хоста в его Docker-сети, например `AGENTHUB_BASE_URL=http://172.20.0.1:8095`.
- В секции провайдера задаётся `execution_mode = "host"` и `binary_path` до локального CLI (например, `/home/vostrikov/.local/bin/agy`).
- Запуск: `AGENTHUB_CONFIG_FILE=config/agenthub.host.toml cargo run -p agenthub-server` (или собранный бинарник `agenthub-server`).

---

## Headless-авторизация провайдеров (без веб-интерфейса)

После запуска контейнера все объявленные в `[[accounts]]` аккаунты создаются в БД в изолированных каталогах `/var/lib/agenthub/profiles/<account_id>`.

Посмотреть список аккаунтов и рекомендованный flow для каждого провайдера:

```bash
docker compose exec -T agenthub-server \
  agenthub-server accounts list --config /etc/agenthub/agenthub.toml
```

Запустить вход под нужным аккаунтом:

```bash
docker compose exec -it agenthub-server \
  agenthub-server auth login --config /etc/agenthub/agenthub.toml --account grok-main@example.com
```

Как работает `auth login` для каждого провайдера:

| Провайдер | Flow по умолчанию | Механика |
| --- | --- | --- |
| `grok` | `device_code` | Запускает `grok login --device-auth` в `bwrap`, печатает URL (`https://accounts.x.ai/oauth2/device?...`) и user code, ждёт подтверждения в браузере, проверяет статус через `grok models` и переводит аккаунт в `ACTIVE`. |
| `codex` | `device_code` (опц. `--flow loopback_relay`) | При `device_code` печатает URL и код; при `loopback_relay` печатает OAuth URL и принимает от вас redirect URL (`http://localhost:1455/auth/callback?...`), безопасно проксируя его в песочницу. Проверяется через `codex login status`. |
| `agy`, `gemini` | `pty_code_paste` | Открывает PTY-сессию внутри `bwrap`, печатает OAuth URL, читает код авторизации из вашего терминала и отправляет в CLI. Проверяется через `/usage` / `/stats`. |

Проверить квоты аккаунта вручную:

```bash
docker compose exec -T agenthub-server \
  agenthub-server accounts probe --config /etc/agenthub/agenthub.toml --account codex-main@example.com
```

---

## Примеры работы с API

Заголовок клиентской аутентификации (для клиента `local-dev` из `config/agenthub.docker.toml`):

```bash
export API_TOKEN="sk-agenthub-local-dev.change-me-local-dev-secret"
export BASE_URL="http://127.0.0.1:8080"
```

### Проверка доступных моделей

```bash
curl -s "$BASE_URL/v1/models" \
  -H "Authorization: Bearer $API_TOKEN" | jq
```

### OpenAI-совместимый Chat Completions

```bash
curl -s "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "pool/auto",
    "messages": [
      {"role": "user", "content": "Кратко опиши статус задачи."}
    ],
    "agenthub": {
      "routing_hint": "grok",
      "reasoning_effort": "medium"
    }
  }' | jq
```

### OpenAI Responses API

```bash
curl -s "$BASE_URL/v1/responses" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "pool/auto",
    "input": "Верни JSON {\"ok\": true}"
  }' | jq
```

### Загрузка и управление файлами (`/v1/files`)

```bash
# Загрузить файл
FILE_ID=$(curl -s "$BASE_URL/v1/files" \
  -H "Authorization: Bearer $API_TOKEN" \
  -F "purpose=user_data" \
  -F "file=@./README.md" | jq -r '.id')

# Список файлов
curl -s "$BASE_URL/v1/files" -H "Authorization: Bearer $API_TOKEN" | jq

# Удалить файл
curl -s -X DELETE "$BASE_URL/v1/files/$FILE_ID" -H "Authorization: Bearer $API_TOKEN" | jq
```

### Анализ документов (`/v1/documents/analyze`)

Поддерживает `execution_mode`: `sync`, `async`, `sse`.

```bash
# Асинхронный запуск с пресетом
JOB_ID=$(curl -s "$BASE_URL/v1/documents/analyze" \
  -H "Authorization: Bearer $API_TOKEN" \
  -F "execution_mode=async" \
  -F "preset=code-architect" \
  -F "instructions=Проверь файл и кратко перечисли ключевые разделы." \
  -F "files[]=@./README.md" | jq -r '.job_id')

# Статус и результат задачи
curl -s "$BASE_URL/v1/jobs/$JOB_ID" -H "Authorization: Bearer $API_TOKEN" | jq
curl -s "$BASE_URL/v1/jobs/$JOB_ID/result" -H "Authorization: Bearer $API_TOKEN" | jq

# Отмена задачи (если ещё выполняется)
curl -s -X POST "$BASE_URL/v1/jobs/$JOB_ID/cancel" -H "Authorization: Bearer $API_TOKEN" | jq
```

### Каталог и диалог с вложениями

`GET /v1/catalog` требует `catalog:read`. Каждая запись содержит доступную клиенту учётку, модель, допустимые значения `reasoning_effort` и состояние. Для закрепления учётки передайте её UUID и модель в `target`. Именованный маршрут CLI принимает имя провайдера или его имя с суффиксом `_cli`. Общий CLI-пул имеет идентификатор `pool/auto`.

```bash
curl -s "$BASE_URL/v1/jobs" -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" -H "Idempotency-Key: $CALL_ID" \
  -d "$(jq -n --arg a "$ACCOUNT_ID" --arg f "$FILE_ID" '{
    messages:[{role:"user",content:"Разбери приложенную смету"}],
    attachments:[{file_id:$f}],target:{account_id:$a,model:"gemini-4-neon",
    reasoning_effort:"high",failover_policy:"none"}
  }')"
```

`POST /v1/jobs` требует `chat:write`, а для вложений также `files:read` или `documents:analyze`. Асинхронный ответ `202` содержит `job_id` и `request_sha256`. Потерянный ответ можно восстановить через `GET /v1/jobs/by-idempotency/{key}`. Повтор ключа с другим запросом возвращает `409`. После завершения `GET /v1/jobs/{id}/receipt` отдаёт квитанцию и попытки в течение срока хранения метаданных. Оба GET требуют `jobs:read`.

Задайте `execution_mode` равным `sync` для ответа с результатом и квитанцией или `sse` для событий хода выполнения. Следующий ход может указать `previous_job_id` завершённой задачи своего тенанта. Файлы и история копируются до подтверждения приёма. Платный резерв для диалога требует `pool_then_http`, `allow_paid_fallback: true` и разрешения внешней передачи у клиента.

Контракты доступны в [схеме запроса](config/schemas/agenthub_job_request.v1.schema.json), [схеме каталога](config/schemas/agenthub_catalog.v1.schema.json) и [схеме квитанции](config/schemas/agenthub_terminal_receipt.v1.schema.json).


### Платные HTTP-аккаунты

`POST /admin/api/api-accounts` создаёт аккаунт с `label`, `adapter`, `origin` и `secret_ref` вида `env:VARIABLE` или `file:/path/to/key`. Секрет разрешается в окружении исполнителя. Доступ клиентов задают `owner_tenant_id`, `allowed_tenants` и `allow_shared_tenants`. `GET` списка и `GET /admin/api/api-accounts/{id}` возвращают параметры и число активных вызовов. `PATCH` обновляет настройки, включая ссылку на секрет. `DELETE` отключает аккаунт и сохраняет его UUID для квитанций.

Опубликуйте модель через `PUT /admin/api/models/{provider}/{model_id}` с `enforces_output_token_cap: true` и тарифами USD в `pricing`. Каталог возвращает для HTTP-цели `kind: api`, `billing_mode: metered_api` и `pricing.max_cost_usd`, ограниченный лимитами клиента и аккаунта. Прямая отправка на такой аккаунт использует его UUID и `failover_policy: none`.

`max_concurrency`, `max_cost_usd_per_job` и опциональный `daily_budget_usd` действуют на всех исполнителях. Суточный бюджет использует дату отправки в UTC. Неопределённая стоимость отправленной попытки занимает её резерв до конца этих суток. Отключение аккаунта запрещает следующие отправки, включая исправления уже начатых задач.


### Вебхуки (`/v1/webhooks`) и MCP (`/mcp`)

Для регистрации отправьте `POST /v1/webhooks` с телом
`{"url":"https://hooks.yourdomain.internal/events","connection_id":"alpha"}`.
Внешние хосты разрешаются через `webhooks.allowed_host_suffixes`. Поле `connection_id`
необязательно и по умолчанию равно `default`. Значение должно соответствовать
`^[a-z0-9][a-z0-9_-]{0,63}$`. Указанный при регистрации идентификатор принадлежит
конкретному получателю. Сохраните `signing_secret` из ответа в хранилище секретов.
`GET /v1/webhooks` возвращает активные регистрации с их `id`, `url` и `connection_id`
без секретов. `DELETE /v1/webhooks/{id}` выключает регистрацию.

Каждая доставка включает `event_id`, `job_id`, `status` и `connection_id`.
В заголовке `X-AgentHub-Signature-256` передаются `t=<unix_seconds>,v1=<hex>`.
Проверьте HMAC-SHA256 от десятичной метки времени, точки и исходных байтов JSON
с секретом регистрации. До обработки и дедупликации по `event_id` проверьте время
и совпадение подписанного `connection_id` с ожидаемым. Не записывайте секрет,
подпись или тело в журнал. [Пример с синтетическим ключом](crates/agenthub-server/tests/agenthub-webhook.json)
закрепляет точный порядок байтов.

При обновлении сначала обеспечьте совместимость получателей с обоими форматами.
Миграция 0012 сохраняет регистрации и очередь. Для прежних URL с единственным
параметром `?connection=<канонический идентификатор>` она переносит это значение,
для остальных устанавливает `default`. Сверьте регистрации через GET. События из
очереди, включая повторные попытки, подписываются при отправке с привязкой
исходной регистрации. После проверки всех отправителей сделайте поле обязательным
на стороне получателя. Перед откатом отправителя верните совместимый режим приёма
и сохраните записи очереди и секреты.

- `POST /mcp` — JSON-RPC 2.0 (`initialize`, `ping`, `tools/list`, `tools/call` с инструментами `list_models`, `get_job`, `get_job_result`, `chat_completions`).

---

## Очистка мусора и Retention

В секции `[retention]` файла конфигурации управляются политики очистки:

```toml
[retention]
orphan_runtime_max_age_secs = 3600
uploads_ttl_hours = 24
files_ttl_hours = 24
results_ttl_hours = 24
auth_sessions_ttl_hours = 24
webhook_delivered_ttl_days = 7
webhook_dead_letter_ttl_days = 30
job_metadata_ttl_days = 90
cleanup_after_job_completion = true
retention_poll_interval_secs = 30
```

- При `cleanup_after_job_completion = true` рабочие каталоги `uploads/<job_id>` и `snapshots/<job_id>` удаляются **сразу** по завершении задачи, сохраняя `results/<job_id>` до истечения `results_ttl_hours`.
- Фоновый цикл (`retention_poll_interval_secs`) удаляет просроченные `/v1/files`, осиротевшие UUID-каталоги в `runtime/` старше `orphan_runtime_max_age_secs` и устаревшие записи БД.
- Ручной запуск очистки:

```bash
docker compose exec -T agenthub-server \
  agenthub-server cleanup run --config /etc/agenthub/agenthub.toml
```

---

## Тестирование и CI

CI описан в [`.github/workflows/ci.yml`](.github/workflows/ci.yml) как граф задач (DAG). Он запускается на push в `main`, на pull request и вручную через `workflow_dispatch`. Расписания нет.

1. **changes**: фильтр путей. В pull request тяжёлые задачи пропускаются, если не менялись Rust-код, Docker-файлы или OCR-сайдкар. Push и ручной запуск проверяют всё.
2. **Быстрые проверки** (параллельно): `lint (workflows and scripts)` (actionlint, shellcheck, zizmor, проверка утечек доменов, `node --check` админки), `lint (rustfmt)`, `lint (dependencies)` (`cargo deny`, `cargo machete`, изоляция графа зависимостей), `lint (clippy)`.
3. **Тесты** (после быстрых проверок, параллельно): `test (unit and contract)` (с `bubblewrap` и `poppler-utils`), `test (PostgreSQL 17 and E2E)` (`postgres_integration`, auth, routing, `ingest_worker`, матрица `phase6` вместе с Compose-сценарием), `test (docling-ocr sidecar)`, `build (Docker image and live API smoke)`.
4. **CI gate**: единственная обязательная проверка. Она падает, если любая задача упала или была отменена.

Все сторонние actions закреплены по полному SHA. Общая установка Rust вынесена в [`.github/actions/setup-rust`](.github/actions/setup-rust/action.yml). Новый запуск на той же ветке отменяет предыдущий.

Локальный запуск тех же проверок (нужны `cargo-deny`, `cargo-machete`, `bubblewrap`, `poppler-utils`):

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked -p agenthub-server --no-default-features --all-targets -- -D warnings
cargo deny --locked check && cargo machete

# Сверка встроенных миграций SQLx с файлами без подключения к БД
cargo test --locked -p agenthub-db --lib
cargo test --locked -p agenthub-server --no-default-features
cargo test --locked --workspace --all-features --exclude agenthub-db

# Интеграционные тесты с PostgreSQL 17:
export TEST_DATABASE_URL=postgres://agenthub:password@127.0.0.1:5432/agenthub_test
cargo test --locked -p agenthub-db --test postgres_integration
cargo test --locked -p agenthub-auth --test auth_security_tests
cargo test --locked -p agenthub-runners --test routing_scenarios
cargo test --locked -p agenthub-server --test ingest_worker -- --include-ignored
# Сценарии deploy:: в phase6 дополнительно требуют Docker.
cargo test --locked -p agenthub-server --test phase6 -- --include-ignored --test-threads=1
```

Предложения по дальнейшим улучшениям собраны в [`PROPOSALS.md`](PROPOSALS.md).

### Изолированный запуск Compose-сценариев phase6

Если Docker исчерпал пул автоматических подсетей, выберите четыре свободные непересекающиеся подсети. Проверьте, что они не конфликтуют с маршрутами хоста и VPN. Ниже приведены примерные адреса. Оба сценария используют уникальные имена проектов. При повторном использовании тех же подсетей запускайте сценарии последовательно.

```bash
(
  export AGENTHUB_APP_SUBNET=10.239.240.0/29
  export AGENTHUB_APP_IP=10.239.240.5
  export AGENTHUB_NGINX_IP=10.239.240.6
  export TEST_AGENTHUB_DB_SUBNET=10.239.240.8/29
  export TEST_AGENTHUB_OCR_SUBNET=10.239.240.16/29
  export TEST_AGENTHUB_DB_ACCESS_SUBNET=10.239.240.24/29
  cargo test -p agenthub-server --test phase6 --locked -- \
    --ignored --test-threads=1 s15_compose_stop s20_docling_first_request
)
```

Переменные `TEST_AGENTHUB_DB_SUBNET`, `TEST_AGENTHUB_OCR_SUBNET` и `TEST_AGENTHUB_DB_ACCESS_SUBNET` задают IPv4 CIDR для `db_net`, `ocr_internal` и тестовой `e2e_db_access` (только s15). Они действуют только во временном файле Compose. Без них Docker выбирает подсети автоматически. Сети БД и OCR сохраняют `internal: true`. Для `app_net` используются штатные переменные развёртывания. При смене подсети укажите два разных адреса внутри неё, оставив свободными шлюз и адрес для запускаемого первым mock-upstream.
