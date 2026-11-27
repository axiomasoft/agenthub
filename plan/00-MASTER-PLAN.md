# 00 — Мастер-план и полная карта репозитория `agenthub`

Этот документ — главный чертёж проекта для Codex. Он фиксирует полную структуру каталогов и файлов репозитория, точную матрицу зависимостей всех 7 крейтов, диаграммы архитектуры и сквозного жизненного цикла запроса, а также глобальные критерии приёмки.

---

## 1. Системная архитектура (Mermaid)

```mermaid
flowchart TB
    subgraph External["Внешние потребители и владелец"]
        Clients["Проекты, SDK и ИИ-агенты\n(Bearer sk-agenthub-<key_id>.<secret>)"]
        AdminUI["Браузер владельца\n(Веб-админка + xterm.js)"]
    end

    subgraph Edge["Nginx Reverse Proxy (:443 TLS 1.2/1.3)"]
        NginxAPI["api.agenthub.internal\n/v1/*, /mcp, /healthz, /readyz\nproxy_buffering off, 600s"]
        NginxAdmin["admin.agenthub.internal\n/admin/* + /admin/ws/*\nmTLS ssl_verify_client on + VPN allowlist"]
    end

    subgraph Server["Единый бинарник agenthub-server (Axum 0.8 + Tokio)"]
        AuthMW["AuthMiddleware\nTenantPrincipal + Scopes\nAdmin + Origin + ws_ticket"]
        Routes["HTTP / SSE / WS / MCP\n15s ': ping' KeepAlive\nIdempotency-Key"]
        IngestCoord["IngestCoordinator\nMultipart streaming -> UUID files"]
        Orch["Orchestrator\nexecute(Arc<JobContext>, ChatRequest)"]
        AuthMgr["agenthub-auth\ndevice-auth / loopback 1455,1457 / PTY"]
        OutboxW["WebhookOutboxWorker\nHMAC-SHA256 + connect-time SSRF guard"]
        Reaper["LeaseReaper & RetentionCleaner\nStartup reconciliation + cgroup v2"]
    end

    subgraph IngestBox["Изолированный парсер (bwrap --unshare-net + cgroup v2)"]
        IngestWorker["agenthub-server ingest-worker\nZIP pre-scan, calamine, quick-xml\nБез сети, без секретов, без профилей"]
    end

    subgraph Storage["Хранение и опциональный OCR"]
        PG[("PostgreSQL 17 (12 таблиц)\ncli_accounts, account_leases (fencing),\naccount_quota_windows, attempt_usage_log,\nagent_presets, execution_jobs, webhook_outbox")]
        FS["Локальное ФС (/var/lib/agenthub)\nprofiles/ (0700), uploads/, staging/,\nsnapshots/ (RO), runtime/, results/"]
        Docling["Опциональный docling-ocr\n(только сканы PDF -> HTML)"]
    end

    subgraph Tiers["Допустимые эшелоны (FallbackProvider per-job)"]
        PoolTier["PoolTierProvider (CLI)\nEligibilityMatrix + PAMWS\nWarmWorkerRegistry (per-job)"]
        HttpTier["HttpFallbackTier\nHttpFallbackContextBuilder\nembacle::OpenAiCompatibleProvider"]
    end

    subgraph Sandboxes["bwrap + cgroup v2 (1 независимый job = 1 песочница)"]
        CliBox["bwrap (DocRead / WorkspaceCompute)\n--ro-bind snapshot /workspace\n--bind /out (+ /scratch)\nОдноразовый $HOME + min credentials"]
        Repair["SmetaRepairExecutor\nSmetaValidator (rust_decimal)\nMetricsProvider на каждом вызове"]
    end

    Clients --> NginxAPI --> AuthMW --> Routes
    AdminUI --> NginxAdmin --> AuthMW
    Routes --> AuthMgr
    Routes --> IngestCoord
    IngestCoord --> IngestWorker
    IngestCoord -. "PDF-сканы" .-> Docling
    IngestWorker --> FS
    Routes --> Orch
    Orch --> PG
    Orch --> PoolTier
    Orch -. "Только при allow_paid_fallback && allow_external_egress" .-> HttpTier
    PoolTier --> CliBox --> Repair
    HttpTier --> Repair
    Repair --> PG
    PG --> OutboxW
    Reaper <--> PG
```

---

## 2. Сквозной поток выполнения `POST /v1/documents/analyze`

```mermaid
sequenceDiagram
    autonumber
    actor Client as Клиент (Tenant)
    participant API as agenthub-server (Axum)
    participant PG as PostgreSQL 17
    participant Ingest as ingest-worker (bwrap --unshare-net)
    participant Orch as Orchestrator + PoolTierProvider
    participant CLI as bwrap + CLI (agy/codex/claude)
    participant Val as SmetaValidator (rust_decimal)
    participant Outbox as WebhookOutboxWorker

    Client->>API: POST /v1/documents/analyze (Bearer, Idempotency-Key, multipart)
    API->>PG: Проверка api_clients (HMAC) + scopes + idempotency_key
    API->>API: Потоковая запись файлов в uploads/<job_id>/<uuid>.bin (лимиты байт/частей)
    API->>PG: INSERT execution_jobs (status='QUEUED', node_id, deadline_at)
    alt execution_mode == async
        API-->>Client: 202 Accepted {job_id, status: "QUEUED"}
    end
    API->>Ingest: Запуск bwrap --unshare-net + cgroup v2 (memory.max=512M)
    Ingest-->>API: /staging/normalized/* + manifest.json + SHA-256
    API->>API: PresetCompiler -> RO snapshot_dir (chmod a-w)
    API->>Orch: execute(Arc<JobContext>, ChatRequest)
    Orch->>PG: EligibilityMatrix + PAMWS + TX acquire_account_lease (generation++)
    PG-->>Orch: AcquiredLease (slot=0, lease_id, generation, expires_at)
    Note over Orch,PG: Фоновый heartbeat каждые ttl/3 по времени PostgreSQL now()
    Orch->>CLI: Запуск bwrap (DocRead/WorkspaceCompute, --ro-bind /workspace, /out)
    CLI-->>Orch: JSON ответ + token usage (metered by MetricsProvider)
    Orch->>Val: JSON Schema + rust_decimal проверка (source_discrepancy vs model error)
    alt Ошибка модели и turn < max_repair_turns
        Orch->>CLI: Точечный repair-ход на ТОМ ЖЕ аккаунте/модели/snapshot (отдельный MetricsProvider)
        CLI-->>Orch: Исправленный JSON + usage
        Orch->>Val: Повторная проверка всего ответа
    end
    Orch->>API: Запись результата в results/<job_id>/<attempt_id>.json
    Orch->>PG: TX finalize_attempt_and_publish (fencing: lease_id, owner, generation, ACTIVE, expires_at>now())
    PG-->>Orch: COMMIT (job=COMPLETED, attempt_usage_log, webhook_outbox)
    alt sync / sse
        API-->>Client: Финальный проверенный JSON (в SSE — один event: result после commit)
    end
    Outbox->>Client: HTTPS POST webhook (HMAC-SHA256, SSRF connect-time check, {event_id, job_id, status})
```

---

## 3. Полная структура каталогов и файлов репозитория `agenthub/`

Codex обязан создать **ровно эту структуру** (каждый файл имеет одну чёткую зону ответственности; не раздувать файлы свыше ~500 строк и не объединять несвязанные модули):

```text
agenthub/
├── Cargo.toml                                    # Корневой Cargo Workspace (из plan/examples/Cargo.workspace.toml)
├── Cargo.lock                                    # Зафиксированные версии зависимостей (генерируется в Phase 0)
├── rust-toolchain.toml                           # Фиксация Rust 1.99.x
├── .gitignore
├── ARCHITECTURE.md                               # Согласованная архитектура (уже существует)
├── config/
│   ├── agenthub.example.toml                     # Полная конфигурация (из plan/examples/config/)
│   ├── schemas/
│   │   ├── manifest.v1.schema.json
│   │   ├── request_manifest.v1.schema.json
│   │   └── smeta_audit_result.v1.schema.json
│   ├── skills/
│   │   └── minstroy-421pr-rules/
│   │       └── SKILL.md                          # Справочные правила Методики 421/пр (монтируется RO)
│   └── seed_presets/
│       ├── smeta-auditor-421pr.toml
│       ├── ks2-contract-matcher.toml
│       └── code-architect.toml
├── migrations/
│   ├── 0001_init_accounts_and_leases.sql         # Из plan/examples/migrations/
│   └── 0002_presets_jobs_clients_outbox.sql      # Из plan/examples/migrations/
├── crates/
│   ├── agenthub-core/                            # [Phase 1] Чистый домен (0 системных/сетевых зависимостей)
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs                            # Реэкспорт публичных модулей
│   │       ├── ids.rs                            # Newtype UUID: TenantId, JobId, AttemptId, AccountId, LeaseId, AuthSessionId
│   │       ├── config.rs                         # Структуры конфигурации ServerConfig, SchedulerConfig, TimeoutConfig, IngestLimits, RetentionConfig
│   │       ├── errors.rs                         # DomainError + классификаторы HTTP/failover/fallback
│   │       ├── models.rs                         # ProviderKind, ContractTier, SandboxPolicy, AccountPolicy, JobContext, AgentPreset, ExecutionStatus
│   │       ├── eligibility.rs                    # EligibilityMatrix + evaluate_candidate() + PolicyDenyReason
│   │       ├── pamws.rs                          # QuotaWindowState, AccountCandidate, score_candidate(), rank_candidates(), fair_tenant_order()
│   │       └── preset_compiler.rs                # 4-уровневый merge, строгий allowlist PerRequestOverrides, генерация файлов/флагов для agy/codex/claude/gemini, SHA-256 хеши
│   │
│   ├── agenthub-db/                              # [Phase 2] PostgreSQL 17 + sqlx
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs                            # DbPool, run_migrations(), seed_presets_from_dir()
│   │   │   ├── error.rs                          # DbError -> DomainError (обработка SQLSTATE 23505 и т.д.)
│   │   │   ├── accounts.rs                       # AccountRepo: CRUD, статус, cooldown, auth_generation++
│   │   │   ├── lease.rs                          # LeaseRepo: acquire_account_lease, heartbeat_lease, finalize_attempt_and_publish, mark_expired_reclaiming, complete_reclaim
│   │   │   ├── quotas.rs                         # QuotaRepo: record_attempt_usage, apply_probe_snapshot (без затирания!), apply_quota_cooldown
│   │   │   ├── jobs.rs                           # JobRepo: create_job_idempotent, get_job_for_tenant, request_cancel, list_queued_fair
│   │   │   ├── presets.rs                        # PresetRepo: CRUD + upsert seed_presets
│   │   │   ├── clients.rs                        # ClientRepo: authenticate_bearer (constant-time HMAC), CRUD
│   │   │   ├── auth_sessions.rs                  # AuthSessionRepo: create/update/expire с уникальной блокировкой на account_id
│   │   │   ├── ws_tickets.rs                     # WsTicketRepo: issue_ticket (SHA-256), redeem_ticket_once
│   │   │   ├── outbox.rs                         # OutboxRepo: fetch_pending_batch (SKIP LOCKED), mark_delivered, schedule_retry_or_dlq
│   │   │   └── retention.rs                      # RetentionRepo: purge_expired_records()
│   │   └── tests/
│   │       └── postgres_integration.rs           # Интеграционные тесты fencing, SKIP LOCKED, quotas, idempotency, ws_tickets, outbox
│   │
│   ├── agenthub-sandbox/                         # [Phase 3] bwrap + cgroup v2 + snapshot + preflight
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── bwrap_cmd.rs                      # BwrapProfile (Ingest, Login, DocRead, WorkspaceCompute), build_bwrap_args(), canonicalize CLI
│   │   │   ├── cgroup.rs                         # CgroupManager (leaf creation, memory.max/pids.max/cpu.max, cgroup.kill, orphan reconciliation)
│   │   │   ├── process_group.rs                  # SpawnedProcess, pre_exec (close_range FD>2, setsid, PR_SET_PDEATHSIG), graceful cancel -> kill
│   │   │   ├── workspace.rs                      # SnapshotPublisher (verify + chmod a-w), AttemptDirs (ephemeral_home, out, scratch + RAII Drop)
│   │   │   └── preflight.rs                      # StartupPreflight + PreflightReport (включая negative shell probe для DocRead и nested bwrap)
│   │   └── tests/
│   │       └── sandbox_linux_tests.rs            # Реальные тесты bwrap на Linux (RO /workspace, canary denial, --unshare-net, kill tree)
│   │
│   ├── agenthub-auth/                            # [Phase 3] Удалённая headless OAuth-активация и PTY
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── secrets.rs                        # SecretResolver (env: / file:), RedactedString, HMAC-SHA256 helper
│   │   │   ├── manager.rs                        # AuthManager (DashMap активных сессий, сериализация с account_leases)
│   │   │   ├── codex_device.rs                   # codex login --device-auth, config.toml, проверка свежести auth.json + codex login status
│   │   │   ├── codex_loopback.rs                 # flock(1455/1457) + RFC 8252 строгий валидатор callback URL + GET без редиректов
│   │   │   ├── pty_flow.rs                       # portable-pty 0.9, парсинг OAuth URL, submit_code, одиночный WS-владелец
│   │   │   └── osc_filter.rs                     # Потоковый санитайзер ANSI/OSC (вырезает OSC 52, OSC 0/1/2, DCS/APC/PM)
│   │   └── tests/
│   │       └── auth_security_tests.rs            # Тесты loopback SSRF/state/replay, OSC filter, device-auth mock
│   │
│   ├── agenthub-ingest/                          # [Phase 5] Изолированный ingest-worker и SmetaValidator
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── magic.rs                          # Определение формата по magic bytes (без доверия имени файла)
│   │   │   ├── zip_guard.rs                      # Потоковый ZIP pre-scanner (защита от ZIP-bomb, path traversal, symlinks)
│   │   │   ├── xlsx_normalizer.rs                # calamine: merge_cells, worksheet_range + worksheet_formula, formula_audit.json, нарезка разделов
│   │   │   ├── gge_xml.rs                        # quick-xml: потоковый разбор .xml/.gge, отказ на DTD/XXE, лимиты глубины/узлов, xml_path
│   │   │   ├── pdf_sidecar.rs                    # Клиент опционального docling-ocr + нарезка pdf_pages (до max_pdf_pages)
│   │   │   ├── worker.rs                         # Логика субкоманды ingest-worker: сборка raw/, normalized/, manifest.json + SHA-256
│   │   │   ├── schema_guard.rs                   # Валидация JSON Schema (root type=object, запрет внешних $ref)
│   │   │   ├── smeta_validator.rs                # Детерминированный валидатор на rust_decimal (source_discrepancy vs model error)
│   │   │   └── smeta_guardrail.rs                # impl embacle::guardrail::Guardrail поверх SmetaValidator
│   │   └── tests/
│   │       └── ingest_and_smeta_tests.rs         # ZIP-bomb, XXE, path traversal, Excel unmerge/formula_audit, GGE XML, rust_decimal тесты
│   │
│   ├── agenthub-runners/                         # [Phase 4] Адаптеры CLI + embacle 0.48.1 + WarmWorkerRegistry
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── types.rs                          # CliExecutionResult, CliErrorKind, JobAbortLatch, PinnedExecutor
│   │   │   ├── agy.rs                            # Холодный agy -p (проверка finished_reason!=print_timeout) + тёплый stream-json
│   │   │   ├── codex.rs                          # Холодный codex -a never exec (проверка turn.failed, /out/result.json) + тёплый app-server JSON-RPC
│   │   │   ├── claude.rs                         # Холодный claude -p (проверка permission_denials, без --bare)
│   │   │   ├── gemini.rs                         # Холодный gemini (GEMINI_CLI_HOME + .gemini/settings.json)
│   │   │   ├── warm_registry.rs                  # WarmWorkerRegistry строго per-job (Mutex 1 turn, LeaseGuard, автоуничтожение)
│   │   │   ├── prober.rs                         # Ленивая/ручная калибровка (codex account/rateLimits/read, agy -p /usage)
│   │   │   ├── http_context.rs                   # HttpFallbackContextBuilder (упаковка нормализованных чанков + схема в контекст)
│   │   │   ├── repair.rs                         # SmetaRepairExecutor (ремонт на закреплённом маршруте + MetricsProvider внутри цикла)
│   │   │   ├── pool_tier.rs                      # PoolTierProvider (impl embacle::types::LlmProvider, 429 по quota_scope_id, fencing)
│   │   │   └── orchestrator.rs                   # Orchestrator::execute(Arc<JobContext>, ChatRequest) + per-job FallbackProvider
│   │   └── tests/
│   │       └── runners_contract_tests.rs         # Контрактные тесты всех 4 CLI на fixtures + mock_cli_harness.sh + repair + fallback
│   │
│   └── agenthub-server/                          # [Phase 6] Axum API, админка, webhook worker, SIGTERM
│       ├── Cargo.toml
│       ├── assets/
│       │   └── admin/
│       │       ├── index.html                    # Однопользовательская админка (управление пулом, квотами, пресетами, OAuth, xterm.js)
│       │       └── app.js                        # Двухшаговый ws-ticket, device-code, loopback paste, PTY terminal
│       ├── src/
│       │   ├── main.rs                           # CLI (clap): `serve`, `ingest-worker`, `preflight`, tracing init (embacle trace ban!)
│       │   ├── state.rs                          # AppState (Arc-хэндлы всех сервисов, shutdown watch channel, PreflightReport)
│       │   ├── auth_mw.rs                        # Bearer client middleware (TenantPrincipal + scopes) и Admin/Origin middleware
│       │   ├── routes_openai.rs                  # GET /v1/models, POST /v1/chat/completions, POST /v1/responses, /v1/files
│       │   ├── routes_documents.rs               # POST /v1/documents/analyze (sync/sse/async), /v1/jobs/{id}[/cancel|/result]
│       │   ├── routes_mcp.rs                     # POST /mcp (Streamable HTTP MCP JSON-RPC 2.0)
│       │   ├── routes_admin.rs                   # /admin/api/* (accounts, presets, jobs, auth flows, ws-ticket, webhooks)
│       │   ├── ws_terminal.rs                    # GET /admin/ws/pty/{session_id} (Origin + admin auth + atomic ws_ticket + OSC filter)
│       │   ├── sse.rs                            # SSE KeepAlive 15s ': ping', заголовки анти-буферизации, прогресс -> 1 проверенный result
│       │   ├── routes_ops.rs                     # GET /healthz, GET /readyz, GET /metrics (Prometheus без PII/high-cardinality)
│       │   ├── metrics.rs                        # Реестр Prometheus-метрик (отдельно job и attempts)
│       │   ├── webhook_worker.rs                 # WebhookOutboxWorker + connect-time DNS/IP SSRF guard + HMAC-SHA256 + backoff/DLQ
│       │   ├── background.rs                     # LeaseReaper + RetentionCleaner + startup reconciliation
│       │   └── shutdown.rs                       # SIGTERM handler: /readyz->503, drain/cancel, grace period -> cgroup.kill
│       └── tests/
│           └── e2e_server_tests.rs               # Полные E2E-тесты (S1..S15 из specs/08)
│
└── deploy/                                       # [Phase 6] Комплект деплоя (из plan/examples/deploy/)
    ├── Dockerfile
    ├── docker-compose.yml                        # Собирает ./docling-ocr в сети ocr_internal (internal: true)
    ├── nginx.conf                                # Профиль systemd (upstream 127.0.0.1:8080)
    ├── nginx.compose.conf                        # Профиль Compose (upstream agenthub-server:8080)
    ├── apparmor-bwrap-setup.sh
    ├── agenthub.service
    └── docling-ocr/                              # Опциональный автономный OCR сайдкар (согласовано с docker-compose.yml!)
        ├── Dockerfile
        └── app.py
```

---

## 4. Точная матрица зависимостей `[dependencies]` каждого крейта

| Крейт | Внутренние крейты | Внешние крейты (все версии из `[workspace.dependencies]`) |
|---|---|---|
| `agenthub-core` | — | `serde`, `serde_json`, `toml`, `chrono`, `uuid`, `rust_decimal`, `sha2`, `hex`, `thiserror`, `jsonschema` |
| `agenthub-db` | `agenthub-core` | `sqlx`, `tokio`, `serde`, `serde_json`, `chrono`, `uuid`, `rust_decimal`, `sha2`, `hmac`, `hex`, `subtle`, `rand`, `thiserror`, `tracing` |
| `agenthub-sandbox` | `agenthub-core` | `tokio`, `nix`, `serde`, `serde_json`, `sha2`, `hex`, `uuid`, `chrono`, `thiserror`, `tracing` |
| `agenthub-auth` | `agenthub-core`, `agenthub-db`, `agenthub-sandbox` | `tokio`, `portable-pty`, `dashmap`, `reqwest`, `url`, `nix`, `serde`, `serde_json`, `sha2`, `hmac`, `hex`, `subtle`, `uuid`, `chrono`, `thiserror`, `tracing` |
| `agenthub-ingest` | `agenthub-core` | `embacle`, `calamine`, `zip`, `quick-xml`, `jsonschema`, `rust_decimal`, `reqwest`, `serde`, `serde_json`, `sha2`, `hex`, `uuid`, `chrono`, `thiserror`, `tracing` |
| `agenthub-runners` | `agenthub-core`, `agenthub-db`, `agenthub-sandbox`, `agenthub-ingest` | `embacle`, `tokio`, `tokio-stream`, `tokio-util`, `async-trait`, `futures`, `dashmap`, `serde`, `serde_json`, `uuid`, `chrono`, `rust_decimal`, `thiserror`, `tracing` |
| `agenthub-server` | все 6 крейтов выше | `embacle`, `axum`, `tower`, `tower-http`, `tokio`, `tokio-stream`, `tokio-util`, `futures`, `reqwest`, `url`, `clap`, `serde`, `serde_json`, `toml`, `sha2`, `hmac`, `hex`, `subtle`, `uuid`, `chrono`, `rust_decimal`, `tracing`, `tracing-subscriber`, `thiserror` |

---

## 5. Глобальные критерии готовности (Global Definition of Done)

1. `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` — **0 ошибок, 0 предупреждений**, зафиксированный `Cargo.lock`.
2. Все 15 негативных тестов безопасности `S1..S15` из [specs/08-testing-and-verification.md](specs/08-testing-and-verification.md) зелёные.
3. Все 4 CLI-адаптера проверены на всех 5+ исходах (`success`, `rate_limit`, `auth_error`, `print_timeout`/`turn_failed`/`permission_denial`, `eof_after_send -> UnknownOutcome`) через `mock_cli_harness.sh` и фикстуры.
4. `docker compose -f deploy/docker-compose.yml config` валиден, `deploy/nginx.conf` закрывает **оба** `/admin/` и `/admin/ws/`, `deploy/agenthub.service` включает `Delegate=yes`.
