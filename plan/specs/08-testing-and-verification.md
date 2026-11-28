# Спецификация 08 — Стратегия тестирования, Mock CLI Harness и полная матрица приёмки

## 1. Пирамида тестирования

1. **Unit-тесты (`agenthub-core`, `agenthub-ingest`, `agenthub-sandbox`, `agenthub-auth`):**
   - Детерминированные (без сети, с явным `now: DateTime<Utc>`).
   - Обязательный **тест десериализации конфига и seed-пресетов** в Phase 0/1: `agenthub.example.toml` и все 3 `seed_presets/*.toml` парсятся в реальные Rust-структуры с проверкой непустого `system_prompt` и всех полей!
   - Обязательный `rustfmt --check` и compile-test всех примеров из `plan/examples/rust/`.
2. **Контрактные тесты адаптеров (`agenthub-runners` + `plan/examples/fixtures/` + `mock_cli_harness.sh`):**
   - Против [mock_cli_harness.sh](../examples/mock_cli/mock_cli_harness.sh) для всех 4 провайдеров (`agy`, `codex`, `claude`, `gemini`) и всех режимов: `success`, `rate_limit`, `auth_error`, `print_timeout`, `turn_failed`, `permission_denial`, `eof_after_send`, `slow_cancel`, `invalid_arithmetic`, `repair_once`, `warm_agy_stream`, `warm_codex_app_server`.
   - Фикстура [codex_app_server_rpc.jsonl](../examples/fixtures/codex_app_server_rpc.jsonl) валидируется по **всем 5 типам схем** `codex-cli 0.172.0` (`v1/InitializeResponse.json`, `v2/ThreadStartResponse.json`, `v2/TurnStartResponse.json`, `v2/TurnCompletedNotification.json`, `v2/GetAccountRateLimitsResponse.json`).
   - В Phase 0/1 эталонные файлы из `plan/examples/rust/` переносятся в целевые крейты (`crates/agenthub-*/src/`) и проходят компиляцию, `rustfmt --check` и `cargo clippy -- -D warnings` в составе workspace!
   - В Phase 4 `SmetaRepairExecutor` тестируется с подставным `StubResponseValidator` (трейт `agenthub_core::validation::ResponseValidator`); в Phase 5 прогоняется совместный интеграционный тест с реальным `SmetaValidator` + `EstimateSourceIndex`!
3. **Интеграционные тесты PostgreSQL 17 (`agenthub-db`):**
   - Против реального PostgreSQL 17 (`TEST_DATABASE_URL`).
   - Включают: **1 `QUEUED` job + 2 свободных аккаунта** (только 1 диспетчер побеждает!), **10 задач на 1 аккаунт** (только 1 `account_lease`), пересечение границы TTL под строчной блокировкой (`clock_timestamp()`!), падение до `dispatched_at` (`FAILED_ORPHANED`) vs после `dispatched_at` (`UNKNOWN_OUTCOME`), повтор успешной финализации (`AlreadyPublished`!), гонка `cancel` vs `commit`, доставка outbox на **2 разных endpoint одного tenant**, единая сериализация `work`/`login`/`refresh`/`probe` на `(account_id, slot=0)`, запоздалая квотная проба.
4. **Реальные Linux-тесты песочницы (`agenthub-sandbox`):**
   - Чтение `/workspace`, `EROFS` при записи в `/workspace`, запрет доступа к canary-файлу хоста И к фиктивному секрету внутри текущего смонтированного credentials-каталога, отрицательная проба на shell в `DocRead`, запрет сети в `BwrapProfile::Ingest`, квота `--size` на `/scratch`, cold/warm preflight, остановка дерева процессов.
5. **E2E-тесты (`agenthub-server`):**
   - Полный Axum-сервер + PostgreSQL 17 + `mock_cli_harness.sh` + 2 mock HTTP-резерва (проверка независимых ключей `QuotaCooldowns`!) + mock webhook transport + реальный запуск через Nginx/Compose (в deploy-гейте).

---

## 2. Полная матрица обязательных негативных и приёмочных тестов (S1–S20)

| # | Сценарий | Ожидаемый результат |
|---|---|---|
| S1 | 2 параллельные задачи с разными пресетами и документами | Полная изоляция `/workspace`, `$HOME`, истории; отсутствие посторонних файлов в RW credentials после завершения job |
| S2 | Попытка записи агентом в `/workspace/*` | Отказ ядра `EROFS`, snapshot не изменён |
| S3 | Попытка модели вызвать shell в `DocRead` + попытка прочитать фиктивный секрет текущего профиля | Отклоняется на preflight и в `PresetCompiler` |
| S4 | Клиент передаёт в `overrides` повышение `sandbox_policy`, `allowed_tools`, `allow_external_egress`, `max_cost_usd` | `403 PolicyDenied` |
| S5 | Имя файла `../../AGENTS.md`, ZIP path traversal, ZIP-bomb (500 МБ распаковки в 50 КБ архиве) | Отклонён в `ingest-worker` до аллокаций в `calamine`; HTTP-сервер не затронут |
| S6 | XML с `<!DOCTYPE` / XXE / превышением глубины | Мгновенный отказ `ingest-worker` |
| S7 | Потеря аренды (TTL истёк до/во время ожидания lock — `clock_timestamp() >= expires_at`) + поздняя финализация | `finalize_attempt_and_publish` откатывается (`LeaseLost`), результат и `webhook_outbox` не созданы |
| S8 | Сбой БД / `LeaseLost` / `Cancelled` / `UnknownOutcome` при включённом платном HTTP-резерве | Платный HTTP-резерв **НЕ вызывается** (`calls == 0`) |
| S9 | Ошибка арифметики модели в смете при `sse` (как на CLI, так и на платном HTTP-резерве!) | В SSE только `progress` и `: ping`; ремонт на том же маршруте; `MetricsProvider` фиксирует 2 раздельных вызова; при ошибке в середине ремонта смена провайдера заблокирована; `event: result` уходит 1 раз после commit |
| S10 | Реальная ошибка в исходном Excel (`source_discrepancy = true` с верным пересчётом) vs пустой `sections: []` / выдуманная координата / пропущенная строка / переполнение Decimal | Реальное расхождение источника проходит (0 ремонтов); пустой отчёт, выдуманная координата, пропуск строки и overflow отклоняются `SmetaValidator` с точным `json_pointer` |
| S11 | Loopback callback URL с `http://169.254.169.254/...`, неверным `state`, чужим портом, редиректом или повтором | `400 Bad Request`, ни одного исходящего GET |
| S12 | Webhook URL на `127.0.0.1`, `10.0.0.1`, `169.254.169.254`, `::ffff:127.0.0.1`, вне `allowed_host_suffixes` или HTTP-редирект | Блокируется на регистрации / connect-time SSRF-проверке; payload строго `{event_id, job_id, status}` |
| S13 | WebSocket PTY с чужим `Origin`, без `X-Admin-Client-Verify: SUCCESS` или с повторным `ws_ticket` / 2-м одновременным подключением | `403` / `401` / `409` |
| S14 | `RUST_LOG=trace` + JSON и non-JSON (plain text) ошибка upstream HTTP с уникальной канарейкой из документа + OAuth-коды | В логах 0 вхождений канарейки, Bearer-токена, OAuth-кода (подавлены `embacle::http_api=warn` и `embacle::vendor_log=error`) |
| S15 | `SIGTERM` во время активной задачи (systemd и Compose `stop_grace_period: 45s`) | `/readyz` немедленно `503`, задача отменена, cgroup пуста, `account_lease` закрыт |
| S16 | 1 `QUEUED` job + 2 свободных аккаунта + 2 конкурирующих диспетчера | Ровно 1 попытка и 1 lease; провайдеру уходит ровно 1 запрос |
| S17 | Рестарт сервера после `202 Accepted` (async job) + повтор успешной финализации | После рестарта job корректно исполняется из `request_manifest.json` + неизменяемой `(preset_slug, preset_version)`; повтор финализации возвращает `AlreadyPublished` |
| S18 | 2 платных HTTP-резерва (`fallback_deepseek`, `fallback_openrouter`), 1-й получает 429 | Разные ключи `QuotaCooldowns` (не `"local"`!), переключение на 2-й маршрут; модель без записи в `http_pricing` → `PolicyDenied` |
| S19 | Положительный MCP цикл `initialize → tools/list → tools/call` + `/v1/files` (TTL → `410 Gone`) + `/v1/responses` (`unsupported_parameter` → `400`) | Все контракты строго соблюдены |
| S20 | Автономный первый запрос к `docling-ocr` в сети `internal: true` (без интернета) + тест превышения `MAX_PIXELS_PER_PAGE` и таймаута worker | Корректный HTML-ответ без выхода в интернет; тяжёлый PDF отклонён `422`/`504` с убийством дочернего процесса |

---

## 3. Команды проверки для Codex

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --lib
export TEST_DATABASE_URL="postgres://agenthub:agenthub@127.0.0.1:5432/agenthub_test"
cargo test --workspace -- --test-threads=4
# Для полной матрицы задайте TEST_AGENTHUB_NGINX и TEST_AGENTHUB_WEBHOOK_REDIRECT_URL.
# Нужны Docker Compose с доступным daemon и user systemd с делегированием cgroup v2.
cargo test -p agenthub-server --test phase6 -- --include-ignored --test-threads=1
docker compose -f deploy/docker-compose.yml --profile ocr config --quiet
```
