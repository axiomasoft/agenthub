# Фаза 6 — Сервер `agenthub-server`, Webhook Outbox, `SIGTERM`, Observability и `deploy/`

**Цель фазы:** собрать финальный бинарник `agenthub-server` (HTTP/SSE/WS/MCP + субкоманда `ingest-worker` + outbox worker + startup reconciliation + graceful shutdown), встроенную однопользовательскую веб-админку и готовый комплект деплоя (`Dockerfile`, `docker-compose.yml`, `nginx.conf`, `nginx.compose.conf`, `apparmor-bwrap-setup.sh`, `agenthub.service`, `deploy/docling-ocr/`).

**Опорные спецификации и примеры:**
- [specs/07-api-webhooks-and-deploy.md](../specs/07-api-webhooks-and-deploy.md)
- [specs/08-testing-and-verification.md](../specs/08-testing-and-verification.md)
- [examples/deploy/](../examples/deploy/)

---

## Задачи фазы

1. **Точка входа (`crates/agenthub-server/src/main.rs`) и субкоманды:**
   - `agenthub-server serve --config /etc/agenthub/agenthub.toml`:
     1. Инициализация `tracing` с жёсткими директивами `embacle::http_api=warn`, `embacle::http_api::openai_compatible=warn`, `embacle::vendor_log=error` (блокировка `body_preview` и `vendor_log` даже при `RUST_LOG=trace`!).
     2. Подключение к PostgreSQL 17, прогон миграций, идемпотентная загрузка `seed_presets` (`agent_presets(slug, version)`).
     3. Startup reconciliation: сверка `account_leases` (`work`/`login`/`refresh`/`probe`) для текущего `node_id` с живыми cgroup `attempt-*`/`ingest-*`; перевод осиротевших в `RECLAIMING` → `cgroup.kill` → `RECLAIMED`; уборка осиротевших upload/staging каталогов без записи в БД; подхват незавершённых `QUEUED` задач из `request_manifest.json`.
     4. Per-route startup preflight (`agenthub-sandbox::preflight`) под реальным UID/AppArmor → публикация `PreflightReport` в `/readyz` (сбой одного CLI отключает только его маршрут, позволяя стартовать остальным маршрутам!).
     5. Запуск `WebhookOutboxWorker`, `LeaseReaper`, `RetentionCleaner` и Axum-сервера с `DefaultBodyLimit` = `110 MiB` и `SIGTERM` graceful shutdown.
   - `agenthub-server ingest-worker`: изолированный подпроцесс парсинга файлов внутри `BwrapProfile::Ingest` + cgroup v2.
   - `agenthub-server preflight [--host-only] --config ...`: `--host-only` используется в `ExecStartPre` (`agenthub.service`), полный режим — для диагностики всех маршрутов.
2. **Аутентификация, `tenant_id`, `scopes` (`auth_mw.rs`):**
   - Клиенты (`/v1/*`, `/mcp`): Bearer `sk-agenthub-<key_id>.<secret>` → `api_clients.secret_hmac` (constant-time HMAC), `TenantPrincipal` + проверка `scopes`.
   - Админка (строгое разделение HTTP vs browser WebSocket, см. [specs/07-api-webhooks-and-deploy.md](../specs/07-api-webhooks-and-deploy.md)):
     - `/admin/api/*` (включая `POST /admin/api/auth/{sid}/ws-ticket`): проверка `X-Admin-Client-Verify == "SUCCESS"` **И** `X-Admin-Token` (constant-time).
     - `/admin/ws/pty/{id}`: **без** `X-Admin-Token` (браузерный `WebSocket` API не передаёт кастомные заголовки!) — проверка `X-Admin-Client-Verify == "SUCCESS"`, совпадения `X-Admin-Client-DN` с `admin_user` билета, `Origin ∈ admin_allowed_origins` и атомарного одноразового погашения `ws_ticket` с привязкой к `auth_session_id`.
3. **Маршруты API, Admin UI и Webhook Outbox Worker:**
   - Все контракты строго по [specs/07-api-webhooks-and-deploy.md](../specs/07-api-webhooks-and-deploy.md): OpenAI (`/v1/chat/completions`, `/v1/responses` с `400`/`501` на неподдерживаемые параметры, `/v1/files` поверх таблицы `uploaded_files`, `/v1/models`), `/v1/documents/analyze` (канонический `request_sha256` без зависимости от multipart boundary и `preset_version`, `request_manifest.json` + `fsync` до `202`), `/v1/jobs/{id}[/cancel|/result]` (`410 Gone` после TTL), `/mcp` (`initialize → tools/list → tools/call`), встроенная веб-админка `assets/admin/{index.html, app.js}`, `/healthz`, `/readyz`, `/metrics`.
   - `webhook_worker.rs`: атомарный claim в `DELIVERING` с `claim_expires_at`, 3-польный payload `{event_id, job_id, status}`, `allowed_host_suffixes` default-deny, `no_proxy()`, DNS/IP SSRF guard + `.resolve_to_addrs` (TLS SNI по исходному hostname + подключение к проверенному IP!), запрет редиректов, `WebhookTransport` trait для тестов.
4. **Инфраструктура деплоя (`deploy/` и `deploy/docling-ocr/`):**
   - Раздельные конфиги для systemd ([nginx.conf](../examples/deploy/nginx.conf), [agenthub.service](../examples/deploy/agenthub.service), [apparmor-bwrap-setup.sh](../examples/deploy/apparmor-bwrap-setup.sh)) и Docker Compose ([docker-compose.yml](../examples/deploy/docker-compose.yml) с `stop_grace_period: 45s` и `ocr_internal` `internal: true`, [nginx.compose.conf](../examples/deploy/nginx.compose.conf), [Dockerfile](../examples/deploy/Dockerfile)), автономный `docling-ocr` с предзагруженными весами и `multiprocessing` kill-таймаутом.

---

## Гейт приёмки фазы 6 (финальная приёмка всего пакета)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
docker compose -f deploy/docker-compose.yml --profile ocr config --quiet
```
Плюс обязательные E2E-тесты `S1..S20` из [specs/08-testing-and-verification.md](../specs/08-testing-and-verification.md), включая:
1. Полный цикл `POST /v1/documents/analyze` (`sync`, `sse` без непроверенного вывода, `async 202` + рестарт после `202` + `Idempotency-Key` с другим multipart boundary + `409` при другом содержимом + `410 Gone` после ретеншна).
2. Положительный MCP цикл `initialize → tools/list → tools/call` + `/v1/files` + `/v1/responses` (`unsupported_parameter`).
3. Webhook outbox: доставка двум endpoints одного `tenant_id` через тестовый `WebhookTransport` + проверка production SSRF-блокировки (`127.0.0.1`, `169.254.169.254`, `10.0.0.1`, `::ffff:127.0.0.1`, редиректы, default-deny allowlist).
4. Admin/WS security: отклонение чужого `Origin`, отсутствие `X-Admin-Client-Verify`, повторный `ws_ticket`, 2-е одновременное WS-подключение, проверка проксирования через реальный Nginx.
5. `SIGTERM` graceful shutdown (и в systemd, и через Compose `stop_grace_period: 45s`) + тест автономного `docling-ocr` в сети `internal: true` без интернета.
