# План реализации `agenthub` (инструкция для Codex)

Этот каталог содержит **полностью самодостаточный, пофазный план реализации** серверного шлюза и оркестратора пула CLI-агентов **`agenthub`** на языке **Rust (edition 2024)**.

> **Источник архитектуры:** [ARCHITECTURE.md](../ARCHITECTURE.md) (согласовано с GPT-6.2-Astra, статус `READY`).  
> **Исходный аудит (справочно):** [tmp/Единый Шлюз Пула CLI-Агентов.md](../tmp/%D0%95%D0%B4%D0%B8%D0%BD%D1%8B%D0%B9%20%D0%A8%D0%BB%D1%8E%D0%B7%20%D0%9F%D1%83%D0%BB%D0%B0%20CLI-%D0%90%D0%B3%D0%B5%D0%BD%D1%82%D0%BE%D0%B2.md) — **внимание:** при любых расхождениях между исходным аудитом и этим планом (`plan/` + `ARCHITECTURE.md`) **приоритет всегда у `plan/` и `ARCHITECTURE.md`**. В исходном аудите содержатся устаревшие/небезопасные примеры (`--dangerously-skip-permissions`, `active_leases++`, `RunnerError::ProviderUnavailable`, ремонт смет через `QualityGateProvider`), которые намеренно исправлены здесь.

---

## 1. Железные правила для Codex (не нарушать ни в одной фазе)

1. **Именование:** корневой Cargo Workspace и пакет — `agenthub`; крейты — `agenthub-core`, `agenthub-db`, `agenthub-sandbox`, `agenthub-runners`, `agenthub-auth`, `agenthub-ingest`, `agenthub-server`; каталоги данных — `/var/lib/agenthub/...`; префикс API-ключей — `sk-agenthub-...`.
2. **Никакого перехвата OAuth-токенов:** запускаются только официальные немодифицированные бинарники (`agy`, `codex`, `claude`, `gemini`) как дочерние процессы внутри `bwrap`. Никаких запросов к внутренним недокументированным HTTP API (`v1internal`, `wham/usage`) с украденными токенами.
3. **Никаких `--dangerously-skip-permissions` в эталонных профилях**, никакого shell (`sh -c`) при сборке команд `bwrap` или CLI, никакого `--ignore-user-config` для `codex`.
4. **Неизменяемый `/workspace` (`--ro-bind`):** входные файлы, `manifest.json`, `AGENTS.md`, `.agents/`, `schema.json` монтируются **строго read-only**. Выходные файлы CLI пишутся в отдельный `/out`, временные вычисления — в отдельный `/scratch`. `$HOME` одноразовый на каждый job (проецируется только минимальный credentials-контур).
5. **Изоляция job и `WarmWorkerRegistry`:** каждый независимый `job_id` получает новую песочницу `bwrap` и новый процесс CLI. `WarmWorkerRegistry` удерживает живой процесс **только в пределах того же `job_id`** (например, для шага ремонта) и удерживает `account_lease` всё время жизни worker.
6. **Полный fencing в PostgreSQL (`clock_timestamp()`):** никакого счётчика `active_leases++`. Владение профилем для всех операций (`work`, `login`, `refresh`, `probe`) сериализуется через единую таблицу `account_leases` с `generation`, `owner_instance`, `node_id`, `cgroup_path`, `state`, `expires_at` и частичным уникальным индексом `(account_id, slot) WHERE state IN ('ACTIVE', 'RECLAIMING')`. И heartbeat, и транзакционная финализация/публикация обязаны атомарно проверять `id`, `owner_instance`, `generation`, `state = 'ACTIVE' AND clock_timestamp() < expires_at` (с `SET LOCAL lock_timeout = '2s'`). Захват задачи и аккаунта идёт в одной транзакции в порядке `execution_jobs` → `cli_accounts`.
7. **Граница `embacle =0.48.1`:** доменный `JobContext` живёт в `agenthub` и передаётся через per-job адаптер `impl LlmProvider` (никогда в `ChatRequest.messages`). Каждый `[[http_fallbacks]]` оборачивается в `HttpFallbackTier` с уникальным `route_name` (не `"local"`) и полным контуром валидации/ремонта. `MetricsProvider` стоит **внутри цикла ремонта** на каждом физическом вызове; после входа в ремонт смена провайдера заблокирована. `QualityGateProvider` **не используется** для смет/structured-JSON. Ошибки БД/политики/потери аренды **никогда** не проваливаются в платный HTTP-резерв. Для `embacle::http_api` выставлен уровень `warn`, для `embacle::vendor_log` — `error`.
8. **Изолированный ingest:** недоверенный разбор `.xlsx`/`.xls`/`.xml`/`.gge`/PDF-staging запускается как субкоманда `agenthub-server ingest-worker` внутри `bwrap --unshare-net` + cgroup v2 без секретов и профилей.
9. **Достоверность смет (`rust_decimal`):** «расхождение в исходном документе» — валидный бизнес-результат аудита; ремонт (`SmetaRepairExecutor`) исправляет только ошибку модели на **том же закреплённом маршруте** без смены провайдера.
10. **Верификация перед переходом к следующей фазе:** каждая фаза завершается прогоном её обязательных команд (`cargo check`, `cargo test`, `cargo clippy -- -D warnings`, интеграционные и негативные тесты). Не переходить к фазе `N+1`, пока не зелёны все гейты фазы `N`.

---

## 2. Навигация по плану

### Порядок исполнения фаз
| Фаза | Файл | Крейт / область | Главный гейт приёмки |
|---|---|---|---|
| **0** | [phase-00-workspace-scaffold.md](phases/phase-00-workspace-scaffold.md) | Cargo Workspace, `Cargo.lock`, конфиги, seed-пресеты | `cargo check --workspace` и `cargo test --workspace` зелёные |
| **1** | [phase-01-core-domain.md](phases/phase-01-core-domain.md) | `agenthub-core` | Unit-тесты PAMWS, `EligibilityMatrix`, `PresetCompiler`, allowlist |
| **2** | [phase-02-postgres-leases.md](phases/phase-02-postgres-leases.md) | `agenthub-db`, SQL-миграции | Интеграционные тесты PostgreSQL: fencing, конкурентный `SKIP LOCKED`, outbox |
| **3** | [phase-03-sandbox-and-auth.md](phases/phase-03-sandbox-and-auth.md) | `agenthub-sandbox`, `agenthub-auth` | Тесты 4 профилей `bwrap`, preflight (включая negative `doc_read`), OAuth/loopback/WS-ticket |
| **4** | [phase-04-runners-and-embacle.md](phases/phase-04-runners-and-embacle.md) | `agenthub-runners` | Контрактные тесты всех CLI-фикстур, `PoolTierProvider`, `WarmWorkerRegistry`, repair loop |
| **5** | [phase-05-ingest-and-smeta.md](phases/phase-05-ingest-and-smeta.md) | `agenthub-ingest` | Тесты `ingest-worker` (ZIP-bomb/XXE), `calamine`, `quick-xml`, `SmetaValidator` (`rust_decimal`) |
| **6** | [phase-06-server-api-deploy.md](phases/phase-06-server-api-deploy.md) | `agenthub-server`, `deploy/`, `sidecars/` | E2E-тесты API/SSE/async/webhooks/SSRF/MCP/Admin/WS/SIGTERM + валидация `deploy/` |

### Технические спецификации (`plan/specs/`)
- [00-MASTER-PLAN.md](00-MASTER-PLAN.md) — полная карта файлов репозитория, диаграммы Mermaid, матрица зависимостей крейтов и DoD.
- [09-EXECUTION-ROSTER-AND-GOAL-PROMPT.md](09-EXECUTION-ROSTER-AND-GOAL-PROMPT.md) — матрица исполнителей (`gpt-6.2-sol`, `gpt-6.2-astra`) и ревьюеров (`Gemini 4 Neon`, `GPT-6.2-Astra`), готовый `/goal`-промпт для **Gemini 4 Hydrogen**.
- [01-workspace-and-core.md](specs/01-workspace-and-core.md) — доменные типы, PAMWS, `EligibilityMatrix`, `PresetCompiler`, таксономия ошибок.
- [02-database-and-leases.md](specs/02-database-and-leases.md) — DDL PostgreSQL 17, конечный автомат `account_leases`, fencing SQL, quota ledger, retention TTL.
- [03-sandbox-and-preflight.md](specs/03-sandbox-and-preflight.md) — профили `bwrap`, разрешение symlink, cgroup v2, startup/readiness preflight.
- [04-auth-oauth-and-pty.md](specs/04-auth-oauth-and-pty.md) — `device-auth`, loopback `1455`/`1457` relay (RFC 8252), PTY + opaque WS ticket, секреты и редакция логов.
- [05-runners-and-embacle.md](specs/05-runners-and-embacle.md) — верифицированные сигнатуры `embacle 0.48.1`, порядок декораторов, протоколы `agy`/`codex`/`claude`/`gemini`, `WarmWorkerRegistry`, `HttpFallbackContextBuilder`.
- [06-ingest-and-smeta-guardrail.md](specs/06-ingest-and-smeta-guardrail.md) — изолированный `ingest-worker`, лимиты ZIP/OLE/XML/OCR, `manifest.json`, нормализатор смет, `SmetaValidator` (`rust_decimal`).
- [07-api-webhooks-and-deploy.md](specs/07-api-webhooks-and-deploy.md) — OpenAI/Responses/Files/Documents/Jobs/MCP/Admin/WS API, идемпотентность, webhook outbox + SSRF, таймауты, `SIGTERM`, метрики и `deploy/`.
- [08-testing-and-verification.md](specs/08-testing-and-verification.md) — пирамида тестов, mock CLI harness, матрица wire-фикстур и негативные тесты безопасности.

### Эталонные артефакты и фикстуры (`plan/examples/`)
- Манифест и конфиги: [Cargo.workspace.toml](examples/Cargo.workspace.toml), [agenthub.example.toml](examples/config/agenthub.example.toml), `examples/config/seed_presets/*.toml`
- SQL-миграции: [0001_init_accounts_and_leases.sql](examples/migrations/0001_init_accounts_and_leases.sql), [0002_presets_jobs_clients_outbox.sql](examples/migrations/0002_presets_jobs_clients_outbox.sql)
- Эталонный Rust-код: `examples/rust/{embacle_integration.rs, pamws_scheduler.rs, bwrap_profiles.rs, smeta_validator.rs}`
- JSON-схемы: `examples/schemas/{manifest.v1.schema.json, smeta_audit_result.v1.schema.json}`
- Протокольные фикстуры CLI: `examples/fixtures/*` и мок-харнес [mock_cli_harness.sh](examples/mock_cli/mock_cli_harness.sh)
- Инфраструктура деплоя: `examples/deploy/{Dockerfile, docker-compose.yml, nginx.conf, apparmor-bwrap-setup.sh, agenthub.service, docling-ocr/*}`
