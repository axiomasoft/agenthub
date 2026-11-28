# Спецификация 07 — HTTP/SSE/WS/MCP API, Admin UI, Webhook Outbox, `SIGTERM` и `deploy/` (`agenthub-server`)

---

## 1. Аутентификация, `tenant_id`, `scopes` и единый формат ошибок

### Единый JSON-конверт ошибок API
```json
{
  "error": {
    "code": "unsupported_parameter",
    "message": "Parameter 'previous_response_id' is not supported in agenthub v1",
    "param": "previous_response_id",
    "request_id": "req_0196f8e2..."
  }
}
```
*Для `429 QuotaExhausted` и `503 PoolBusy` обязательно выставляется заголовок `Retry-After: <seconds>`.*

### Проверка заголовков и прав
- **Клиентские маршруты (`/v1/*`, `/mcp`):** `Authorization: Bearer sk-agenthub-<key_id>.<secret>` → `api_clients` (constant-time HMAC по `secret_hmac`, `revoked_at IS NULL`) → `TenantPrincipal { tenant_id, scopes, max_concurrent_jobs, max_cost_usd_per_job, allow_external_egress }`.
  - Матрица требуемых `scopes`:
    - `POST /v1/chat/completions`, `POST /v1/responses`, `GET /v1/models` → `chat:write`
    - `POST /v1/documents/analyze` → `documents:analyze`
    - `POST/GET/DELETE /v1/files*` → `files:write` (чтение: `files:read` или `files:write`)
    - `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/result` → `jobs:read`
    - `POST /v1/jobs/{id}/cancel` → `jobs:cancel`
    - `POST /mcp` → `mcp:invoke`
    - `POST/GET/DELETE /v1/webhooks*` → `webhooks:manage`
- **Админские маршруты (`/admin/api/*`, `/admin/ws/*`):**
  - Nginx проверяет mTLS (`ssl_verify_client on`) + IP allowlist + для `/admin/ws/` проверяет `$http_origin == "https://admin.agenthub.internal"` и передаёт **единый заголовок `X-Admin-Client-Verify: SUCCESS`** и `X-Admin-Client-DN`.
  - **Разделение аутентификации HTTP vs WebSocket (учёт ограничений браузерного `WebSocket` API!):**
    - На всех HTTP-маршрутах `/admin/api/*` (включая `POST /admin/api/auth/{sid}/ws-ticket`) Axum проверяет `X-Admin-Client-Verify == "SUCCESS"` **И** `X-Admin-Token` (constant-time против `admin_token_secret_ref`).
    - На WebSocket upgrade `GET /admin/ws/pty/{session_id}?ticket=...` браузерный `WebSocket` API не позволяет задать кастомный заголовок `X-Admin-Token`, поэтому Axum проверяет: (1) `X-Admin-Client-Verify == "SUCCESS"` (mTLS от Nginx), (2) `X-Admin-Client-DN` совпадает с `admin_user` в выданном билете, (3) `Origin ∈ server.admin_allowed_origins`, (4) атомарное одноразовое погашение `ws_ticket` в БД с привязкой к `auth_session_id`.

---

## 2. Точные JSON-контракты всех эндпоинтов

### 2.1. `POST /v1/documents/analyze` (`multipart/form-data`, Axum `DefaultBodyLimit` = `110 MiB`)
- **Части формы (макс. `max_parts = 48`, из них файлов `files[]` ≤ `32`):**
  - `files[]` — 1..32 файла (потоково в `uploads/<job_id>/<uuid>.bin`, суммарно ≤ `100 MiB`, часть ≤ `50 MiB`).
  - `preset` — `string` (опц., slug пресета; при создании фиксируется актуальная `(slug, version)`).
  - `instructions` — `string` (доп. инструкции задачи).
  - `json_schema` — `string` (опц., JSON Schema root `"type": "object"`, без внешних `$ref`, ≤ `256 KiB`).
  - `overrides` — `string` (опц., JSON: только allowlist `{"reasoning_effort": "high", "routing_hint": "agy"}`).
  - `execution_mode` — `"sync" | "sse" | "async"` (по умолчанию `"sync"`).
- **Канонический хеш идемпотентности (`request_sha256`):** вычисляется НЕ от сырых байтов multipart и **НЕ включает текущую `preset_version`** (чтобы ретрай того же запроса после публикации новой версии пресета идемпотентно возвращал исходную job, а не `409 Conflict`!):
  `SHA-256(canonical_json({ preset_slug, instructions, json_schema, overrides, execution_mode, files: sorted_by_sha256([(original_filename, size_bytes, sha256)]) }))`.
- **Порядок публикации `202 Accepted` (режим `async`) + идемпотентность ДО лимита `tenant_id`:**
  1. Потоково сохранить все `files[]` в `uploads/<job_id>/` + записать валидный по [request_manifest.v1.schema.json](../examples/schemas/request_manifest.v1.schema.json) файл `uploads/<job_id>/request_manifest.json` (`fsync`).
  2. В одной транзакции PostgreSQL взять `SELECT pg_advisory_xact_lock(hashtext($tenant_id::text))` (сериализует создание задач одного `tenant_id` через все его API-ключи!):
     - **Сначала** (ДО проверки лимита!) проверить существующий `idempotency_key`: если ключ найден и `request_sha256` совпадает — вернуть исходный `job_id` (даже если у tenant занято `max_concurrent_jobs` активных задач!), при несовпадении `request_sha256` — `409 Conflict` (и удалить свежесозданный каталог `uploads/<job_id>/`);
     - **Затем** (только для новой задачи) проверить `COUNT(*) < max_concurrent_jobs` по всем активным статусам (`'QUEUED'`, `'INGESTING'`, `'RUNNING'`, `'VALIDATING'`, `'REPAIRING'`, совпадает с `idx_execution_jobs_tenant_active`) и зафиксировать `execution_jobs` (`status = 'QUEUED'`, `request_manifest_path`, `preset_slug`, `preset_version`, `request_sha256`, `node_id`).
  3. Только после `COMMIT` вернуть `202 Accepted`.
- **Режим `sse`:**
  - Заголовки: `Content-Type: text/event-stream`, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`.
  - Keepalive: `: ping\n\n` каждые 15 с (не продлевает `job_deadline`!).
  - События:
    ```text
    event: progress
    data: {"job_id":"...","stage":"ingesting"}

    event: progress
    data: {"job_id":"...","stage":"running"}

    event: progress
    data: {"job_id":"...","stage":"repairing","repair_turn":1}

    event: result
    data: {"job_id":"...","status":"COMPLETED","output":{...},"usage":{"input_tokens":12450,"cached_read_tokens":9800,"output_tokens":412},"route":"agy"}
    ```
  - Для валидируемых документов `event: result` отправляется **ровно один раз после успешного `SmetaValidator` и `COMMIT` в PostgreSQL**.

### 2.2. Управление задачами и файлами
- `GET /v1/jobs/{id}` (`jobs:read`, чужой `tenant_id` → `404`):
  ```json
  { "job_id": "...", "status": "COMPLETED", "resolved_route": "agy", "resolved_model": "gemini-4-hydrogen", "usage": {"input_tokens": 12450, "cached_read_tokens": 9800, "output_tokens": 412}, "total_cost_usd": "0.000000", "error_code": null, "created_at": "...", "finished_at": "..." }
  ```
- `GET /v1/jobs/{id}/result` (`jobs:read`, чужой `tenant_id` → `404`; если артефакт очищен по TTL `artifact_purged_at IS NOT NULL` → `410 Gone`; если ещё не завершён → `409 Conflict`).
- `POST /v1/jobs/{id}/cancel` (`jobs:cancel`, чужой `tenant_id` → `404`; идемпотентна: если уже `COMPLETED` → `409 Conflict` с текущим статусом; если `QUEUED` → финализация без CLI lease в `CANCELLED` + outbox; если `RUNNING` → ставит `cancel_requested_at` и посылает `CancellationToken` активному worker).
- `POST /v1/files`, `GET /v1/files/{id}`, `DELETE /v1/files/{id}` (`files:write`/`files:read`, таблица `uploaded_files`, `purpose ∈ ["user_data", "assistants"]`, при истёкшем TTL → `410 Gone`).

### 2.3. OpenAI (`/v1/chat/completions`, `/v1/responses`, `/v1/models`) и MCP (`POST /mcp`)
- **`POST /v1/chat/completions`** (OpenAI wire format — в OpenAI Python SDK параметр `extra_body={"agenthub": {...}}` сливается в **корень** передаваемого JSON-тела!):
  - Запрос (wire JSON):
    ```json
    {
      "model": "pool/auto",
      "messages": [{"role": "system", "content": "..."}, {"role": "user", "content": "..."}],
      "stream": false,
      "max_tokens": 4096,
      "response_format": { "type": "json_schema", "json_schema": { "name": "out", "schema": {"type": "object", "properties": {}} } },
      "agenthub": {
        "preset": "code-architect",
        "reasoning_effort": "high",
        "routing_hint": "codex",
        "idempotency_key": "..."
      }
    }
    ```
  - Ответ (`stream: false`): стандартный `chat.completion` (`id`, `object`, `created`, `model`, `choices[0].message`, `choices[0].finish_reason`, `usage.{prompt_tokens, completion_tokens, total_tokens, prompt_tokens_details.cached_tokens}`).
  - Ответ (`stream: true`): SSE `data: {"id":"...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"..."},"finish_reason":null}]}\n\n` + `: ping\n\n` каждые 15 с + `data: [DONE]\n\n` (обрыв посреди потока завершает поток без склейки двух попыток; учёт ведётся через `MeteredChatStream`).
- **`POST /v1/responses`:** поддерживаются `model`, `input`, `instructions`, `text.format` (`text|json_object|json_schema`), `max_output_tokens` (только для разрешённых HTTP-маршрутов), `stream`, `metadata`. В `text.format` для `json_schema` поддерживаются поля `name` и `schema`. Любое неизвестное/неподдерживаемое поле (`previous_response_id`, `background`, `audio`, `computer_use`) → `400` / `501` с `code: "unsupported_parameter"`.
- **`POST /mcp`** (Streamable HTTP MCP JSON-RPC 2.0, `mcp:invoke`): `initialize`, `tools/list`, `tools/call`.

### 2.4. Точные Admin API DTO и встроенная веб-админка (`assets/admin/{index.html, app.js}`)
- **`POST /admin/api/accounts`** (создание аккаунта с матрицей допуска):
  - Запрос:
    ```json
    {
      "provider": "agy",
      "contract_tier": "personal_subscription",
      "email_label": "ultra-1@gmail.com",
      "node_id": "node-eu-1",
      "owner_tenant_id": "0196f8e2-...",
      "allowed_tenants": [],
      "allow_shared_tenants": false,
      "allow_auto_failover_on_429": false,
      "allow_background_probe": false,
      "allow_external_data_egress": true,
      "default_quota_scope_id": "agy:ultra-1:gemini",
      "allowed_models": ["gemini-4-hydrogen", "gemini-4-neon"],
      "denied_models": ["claude-opus-5.5"]
    }
    ```
  - Ответ (`201 Created`):
    ```json
    {
      "account_id": "0196f8e2-77aa-7111-8a01-100000000010",
      "provider": "agy",
      "contract_tier": "personal_subscription",
      "email_label": "ultra-1@gmail.com",
      "node_id": "node-eu-1",
      "status": "PENDING_AUTH",
      "default_quota_scope_id": "agy:ultra-1:gemini",
      "created_at": "2026-11-27T16:00:00Z"
    }
    ```
- **`POST /admin/api/presets/{slug}/versions`** (создание неизменяемой версии `version + 1` пресета — старые версии не мутируются!):
  - Запрос:
    ```json
    {
      "title": "Аудитор ЛСР 421/пр",
      "system_prompt": "...",
      "preferred_models": {"agy": "gemini-4-hydrogen", "codex": "gpt-6.1-sol"},
      "reasoning_effort": "high",
      "max_reasoning_effort": "xhigh",
      "sandbox_policy": "doc_read",
      "allowed_tools": ["view_file", "grep_search"],
      "skills_enabled": ["minstroy-421pr-rules"],
      "mcp_servers": {},
      "default_json_schema": {"type": "object", "properties": {}},
      "enable_smeta_validator": true,
      "max_repair_turns": 1,
      "methodology_config": {"version": "421pr-2024", "rounding_scale": 2, "line_tolerance": "0.02", "section_tolerance": "0.05", "vat_rate": "0.20"}
    }
    ```
  - Ответ (`201 Created`):
    ```json
    {
      "slug": "smeta-auditor-421pr",
      "version": 2,
      "title": "Аудитор ЛСР 421/пр",
      "effective_preset_hash": "sha256:9f86d081...",
      "created_at": "2026-11-27T16:05:00Z"
    }
    ```
- **`POST /admin/api/auth/{sid}/ws-ticket`** (выдача одноразового 30-секундного билета для браузерного PTY WebSocket, требует `X-Admin-Client-Verify: SUCCESS` + `X-Admin-Token` + `X-Admin-Client-DN`):
  - Ответ (`200 OK`):
    ```json
    {
      "ticket": "wst_7f9c4e2a...",
      "auth_session_id": "0196f8e2-77aa-7111-8a01-300000000001",
      "expires_at": "2026-11-27T16:05:30Z",
      "ws_url": "/admin/ws/pty/0196f8e2-77aa-7111-8a01-300000000001?ticket=wst_7f9c4e2a..."
    }
    ```
- **Встроенный UI (`assets/admin/{index.html, app.js}`):** вкладки «Пулы и аккаунты» (кнопки «Активировать», «Проверить квоту», чекбоксы `EligibilityMatrix`), модалка OAuth (`device_code` / `loopback_relay` / `pty_code_paste` + кнопка «Открыть PTY-консоль» через 2-шаговый `POST /admin/api/auth/{sid}/ws-ticket` → `new WebSocket("wss://" + location.host + resp.ws_url)`), вкладка «Пресеты и задачи» + статус `/readyz`.

---

## 3. Transactional Webhook Outbox и SSRF-защита (`webhook_worker.rs`)

- **Регистрация (`POST /v1/webhooks`, scope `webhooks:manage`):** принимает **только** `{"url": "https://..."}` — клиент **никогда** не может передать серверный `signing_secret_ref`! Сервер проверяет `url` по `webhooks.allowed_host_suffixes` (default-deny при пустом списке!), генерирует случайный 32-байтный signing secret, сохраняет его под внутренним reference и возвращает клиенту **один раз** при создании.
- **Строго 3 поля в payload webhook (соответствует `ARCHITECTURE.md`):**
  ```json
  { "event_id": "550e8400-e29b-41d4-a716-446655440000", "job_id": "7f1c...", "status": "COMPLETED" }
  ```
  *(Стабильный `event_id` один и тот же на всех повторных попытках доставки!)*
- **Атомарный claim без удержания БД-блокировки на сетевом вызове:**
  1. Короткая транзакция:
     ```sql
     WITH batch AS (
         SELECT o.event_id
         FROM webhook_outbox o
         JOIN webhook_endpoints e ON e.id = o.endpoint_id
         WHERE (
             (o.status = 'PENDING' AND o.next_attempt_at <= now())
             OR (o.status = 'DELIVERING' AND o.claim_expires_at <= now())
         )
         ORDER BY o.next_attempt_at ASC
         LIMIT $1
         FOR UPDATE OF o SKIP LOCKED
     )
     UPDATE webhook_outbox o
     SET status = 'DELIVERING',
         claimed_by = $2,
         claim_expires_at = now() + make_interval(secs => $3)
     FROM batch
     WHERE o.event_id = batch.event_id
     RETURNING o.event_id, o.endpoint_id, o.payload, o.attempts;
     ```
  2. Если у `endpoint_id` выставлен `enabled = false` → перевести строку в `CANCELLED`.
  3. **Connect-time SSRF + TLS SNI/hostname проверка (вне транзакции БД!):**
     - `reqwest::ClientBuilder::no_proxy()` (игнорировать `HTTP_PROXY`/`HTTPS_PROXY`!).
     - Резолвим `host:port` через `tokio::net::lookup_host`, проверяем **все** `IpAddr` (запрет loopback, private RFC1918, `fc00::/7`, link-local `169.254/16`, `fe80::/10`, CGNAT `100.64/10`, multicast, unspecified, IPv4-mapped IPv6 `::ffff:...`).
     - Создаём клиент с `.resolve_to_addrs(host, &verified_addrs)` и `.redirect(Policy::none())` — TLS проверяет сертификат по исходному `hostname` (SNI), а TCP коннектится строго к проверенному IP!
     - *(В интеграционных тестах используется инжектируемый `WebhookTransport` trait, чтобы production-политика SSRF никогда не ослаблялась ради тестов!)*
  4. Подпись: `X-AgentHub-Signature-256: t=<unix_ts>,v1=<hex(HMAC-SHA256(secret, "{t}.{raw_body}"))>`.
  5. **Фиксация результата с fencing текущего claim (защита от перезаписи старым worker после истечения `claim_expires_at`!):**
     ```sql
     UPDATE webhook_outbox
     SET status = $3,            -- 'DELIVERED' | 'PENDING' | 'DEAD_LETTER'
         attempts = attempts + 1,
         next_attempt_at = $4,
         last_http_status = $5,
         last_error = $6,
         delivered_at = CASE WHEN $3 = 'DELIVERED' THEN clock_timestamp() ELSE delivered_at END
     WHERE event_id = $1
       AND claimed_by = $2
       AND status = 'DELIVERING'
       AND clock_timestamp() < claim_expires_at;
     ```

---

## 4. `SIGTERM` Graceful Shutdown и Prometheus-метрики

- **При `SIGTERM`:** `/readyz` → `503`, стоп приёма новых lease и новых HTTP-запросов, продолжение heartbeat завершаемых задач, протокольная отмена (`turn/interrupt` / `SIGTERM`), после `shutdown_grace_secs` (30 с; в `agenthub.service` `TimeoutStopSec=45`, в `docker-compose.yml` `stop_grace_period: 45s`) — `cgroup.kill`, финализация lease, очистка runtime-каталогов, закрытие БД.
- **Профили деплоя:**
  - Production Linux host (рекомендуемый для `cgroup_mode = "strict_v2"`): [agenthub.service](../examples/deploy/agenthub.service) + [nginx.conf](../examples/deploy/nginx.conf) + [apparmor-bwrap-setup.sh](../examples/deploy/apparmor-bwrap-setup.sh).
  - Docker Compose (`cgroup_mode = "fallback_pgroup"`): [docker-compose.yml](../examples/deploy/docker-compose.yml) + [nginx.compose.conf](../examples/deploy/nginx.compose.conf) + [Dockerfile](../examples/deploy/Dockerfile).
  - Опциональный автономный OCR сайдкар (`ocr_internal`, `internal: true`): [docling-ocr/Dockerfile](../examples/deploy/docling-ocr/Dockerfile) + [docling-ocr/app.py](../examples/deploy/docling-ocr/app.py).
