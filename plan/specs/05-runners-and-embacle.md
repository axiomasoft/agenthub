# Спецификация 05 — Раннеры официальных CLI, интеграция `embacle 0.48.1` и цикл ремонта (`agenthub-runners`)

Эталонная склейка с `embacle 0.48.1`: [examples/rust/embacle_integration.rs](../examples/rust/embacle_integration.rs).  
Эталонные фикстуры и мок-харнес: [examples/fixtures/](../examples/fixtures/) и [mock_cli_harness.sh](../examples/mock_cli/mock_cli_harness.sh).

---

## 1. Порядок слоёв и обработка ошибок (Mermaid)

```mermaid
flowchart TB
    Entry["Orchestrator::execute(Arc<JobContext>, ChatRequest)"] --> Gate["1. Policy & Eligibility Pre-Filter\nСборка списка ТОЛЬКО допустимых эшелонов\n(учёт tenant, egress, paid_fallback, local_tools, pdf_vision)"]
    Gate --> FB["2. embacle::fallback::FallbackProvider\nResponsePolicy::strict() (FallThrough::ProviderFault)\nОтдельная книга QuotaCooldowns::default() на job_id"]

    FB --> Tier1["Эшелон 1: PoolTierProvider (CLI)\nВыбор аккаунта: EligibilityMatrix + PAMWS\nTX acquire_account_lease (generation++) + heartbeat"]
    FB -. "Только при RateLimit/Auth после исчерпания CLI-пула" .-> Tier2["Эшелон 2: HttpFallbackTier\nУникальный route_name (не 'local'!)\nHttpFallbackContextBuilder (чанки + схема)"]

    Tier1 --> Check429{"Исход CLI?"}
    Check429 -- "429 (quota_scope_id)" --> Q["Карантин quota_scope_id в PG\nallow_auto_failover_on_429?\nДа -> след. независимый аккаунт\nНет / пул пуст -> RunnerError::rate_limit()"]
    Check429 -- "LeaseLost / DB / Cancelled / UnknownOutcome" --> Abort["JobAbortLatch::record()\nВозврат ErrorKind::InvalidRequest\n(is_provider_fault=false -> НЕ вызывает Tier 2!)"]
    Check429 -- "Ответ получен" --> Repair["SmetaRepairExecutor\n(НА ТОМ ЖЕ ЗАКРЕПЛЁННОМ МАРШРУТЕ!)"]

    Tier2 --> Repair
    Repair --> Phys["embacle::metrics::MetricsProvider\n(оборачивает КАЖДЫЙ физический вызов:\nисходный ход и каждый repair-ход отдельно!)"]
    Phys --> Val{"SmetaValidator (rust_decimal)"}
    Val -- "OK (в т.ч. source_discrepancy=true)" --> Pub["TX finalize_attempt_and_publish\n(полный fencing: lease_id, owner, gen, ACTIVE, expires_at>now())"]
    Val -- "Ошибка модели & turn < max_repair_turns" --> Repair
    Val -- "Лимит ремонта исчерпан" --> AbortVal["JobAbortLatch -> ValidationFailed (422)\nНИКОГДА не меняет провайдера!"]
```

---

## 2. Верифицированные сигнатуры `embacle 0.48.1` (из исходников крейта)

- `embacle::types::RunnerError` — **структура** `{ pub kind: ErrorKind, pub message: String }`.
  - Конструкторы с `is_provider_fault() == true`: `RunnerError::rate_limit(svc, msg)`, `RunnerError::auth_failure(msg)`, `RunnerError::timeout(msg)`, `RunnerError::external_service(svc, msg)`, `RunnerError::model_unavailable(model)`, `RunnerError::binary_not_found(bin)`, `RunnerError::internal(msg)`.
  - Конструкторы с `is_provider_fault() == false` (останавливают `FallbackProvider` при `ResponsePolicy::strict()`!): `RunnerError::invalid_request(msg)`, `RunnerError::config(msg)`, `RunnerError::guardrail(msg)`, `RunnerError::context_length(msg)`.
- `embacle::types::TokenUsage` (`#[non_exhaustive]`): создаётся через `TokenUsage::new(prompt, completion, total).with_cache(read, write).with_reasoning(reasoning)`.
- `embacle::fallback::FallbackProvider::new(tiers)?.with_fallthrough(ResponsePolicy::strict()).with_cooldowns(QuotaCooldowns::default())`.
- `embacle::metrics::MetricsProvider::new(Box<dyn LlmProvider>)` + `.report() -> Result<MetricsReport, RunnerError>`.
- `embacle::guardrail::Guardrail`: `name(&self) -> &str`, `check_request(&self, req: &ChatRequest)`, `check_response(&self, req: &ChatRequest, resp: &ChatResponse)`.
- `embacle::http_api::{OpenAiCompatibleConfig, OpenAiCompatibleProvider}` — обязательно задавать уникальное `provider_name` (например `"fallback_deepseek"`).
- **`QualityGateProvider` НЕ использовать** на сметах/structured-JSON (возвращает `Ok` с `finish_reason = "quality_gate_exhausted"`).

---

## 3. Протоколы, парсеры и wire-контракты всех 4 CLI-адаптеров

### 3.1. Общий контракт адаптера (`crates/agenthub-runners/src/types.rs`)
```rust
#[derive(Debug, Clone)]
pub struct CliInvokeRequest {
    pub account: AccountPolicy,
    pub lease: AcquiredLease,
    pub job_ctx: Arc<JobContext>,
    pub compiled_preset: CompiledPreset,
    pub prompt_turn_text: String,        // короткий bootstrap на 1-м ходе или repair-диагностика на 2-м
    pub remaining_deadline: Duration,
    pub cancel_token: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct CliInvokeOutput {
    pub content: String,                 // финальный текст или сериализованный structured JSON
    pub resolved_model: String,
    pub usage: TokenUsage,
    pub finish_reason: String,
    pub duration_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum CliInvokeError {
    #[error("quota refused on scope {quota_scope_id}")]
    QuotaRefusal { quota_scope_id: String, retry_after_secs: Option<u64>, message: String },
    #[error("auth expired: {0}")]
    AuthExpired(String),
    #[error("timeout ({stage:?})")]
    Timeout { stage: TimeoutStage },
    #[error("cancelled")]
    Cancelled,
    #[error("permission denied by CLI sandbox: {0}")]
    PermissionDenied(String),
    #[error("unknown outcome after dispatch: {0}")]
    UnknownOutcome(String),
    #[error("cli fault: {0}")]
    ProcessFault(String),
}
```

### 3.2. `agy.rs` (`agy 1.5.x`)
- **Холодный вызов (`-p ... --output-format json`):** `stdin = Stdio::null()`, `AGY_CLI_DISABLE_AUTO_UPDATE=true`.
- **Парсинг stdout JSON (проверять СТРОГО в этом порядке):**
  1. Если exit code == `3` или stderr содержит `AGY_ERROR:` с `canonical_status == "RESOURCE_EXHAUSTED"` / `error_code == 429` → `QuotaRefusal` (извлечь `model_group`, `retry_after_seconds`).
  2. Если stderr/JSON содержит ошибку авторизации → `AuthExpired`.
  3. Если stdout не парсится как валидный JSON или пуст после старта → `UnknownOutcome`.
  4. Если `json["finished_reason"] == "print_timeout"` (даже при `exit == 0` и `status == "SUCCESS"`!) → `Timeout { stage: IdleNoProgress }` (или `JobDeadline`).
  5. Если `json["status"] != "SUCCESS"` → `ProcessFault`.
  6. Если задана `schema_path`: требовать ненулевой `json["structured_output"]` (иначе `ProcessFault`), сериализовать его в `content`; иначе брать `json["response"]`.
  7. Извлечь `usage.{input_tokens, cache_read_tokens, output_tokens, thinking_tokens}`.
- **Тёплый `stream-json` (только в рамках того же `job_id`):**
  - Ввод в stdin одной строкой: `{"event":"user","message":{"content":"<prompt>"}}\n`.
  - Чтение stdout построчно NDJSON до `{"event":"result", ...}`; при усечённом JSON или EOF до `result` → немедленный `UnknownOutcome` + уничтожение worker.

### 3.3. `codex.rs` (`codex-cli 0.172.x`)
- **Единый источник политики:** все флаги (включая `-c 'features.shell_tool=false'` в `DocRead` и `-c 'sandbox_workspace_write.network_access=false'` в `WorkspaceCompute`) генерируются **исключительно** из `PresetCompiler::compile()` для обоих режимов (cold и warm).
- **Холодный вызов (`codex -a never exec ... --json -o /out/result.json`):** `stdin = Stdio::null()`, **без `--ignore-user-config`**.
- **Парсинг stdout JSONL:**
  1. Читать построчно JSONL:
     - при `type == "turn.failed"`: если `error.code` содержит `rate_limit` / `usage_limit` → `QuotaRefusal`; если `auth` / `unauthorized` → `AuthExpired`; иначе `ProcessFault`. (**Даже при exit code 0!**)
     - при `type == "turn.completed"`: зафиксировать `completed = true` и извлечь `usage.{input_tokens, cached_input_tokens, output_tokens}`.
  2. Если `completed == false` (например, процесс убит/оборван после `turn.started`) → `UnknownOutcome`!
  3. Прочитать `/out/result.json` через `O_NOFOLLOW` с лимитом `max_result_artifact_bytes` (`16 MiB`).
- **Тёплый `codex app-server --listen stdio://` (проверено по JSON Schema `codex-cli 0.172.0`!):**
  1. `-> {"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"agenthub","version":"0.1.0"}}}` → ответ соответствует `v1/InitializeResponse.json` (`codexHome`, `platformFamily`, `platformOs`, `userAgent`).
  2. `-> {"jsonrpc":"2.0","method":"initialized","params":{}}`
  3. `-> {"jsonrpc":"2.0","id":2,"method":"thread/start","params": <compiled_preset.codex_warm_thread_params>}` — параметры берутся **из единого `PresetCompiler`**:
     - для `SandboxPolicy::DocRead`: `{"cwd":"/workspace","sandbox":"read-only","approvalPolicy":"never","config":{"features.shell_tool":false}}`;
     - для `SandboxPolicy::WorkspaceCompute`: `{"cwd":"/scratch","sandbox":"workspace-write","approvalPolicy":"never","config":{"sandbox_workspace_write.network_access":false}}`.
     Ответ соответствует `v2/ThreadStartResponse.json` (`approvalPolicy`, `approvalsReviewer`, `cwd`, `model`, `modelProvider`, `sandbox`, `thread.{id, ...}`) → сохранить `result.thread.id`.
  4. `-> {"jsonrpc":"2.0","id":3,"method":"turn/start","params":{"threadId":thread_id,"input":[{"type":"text","text":"..."}],"model":model,"effort":effort,"outputSchema":schema_opt}}` → ответ соответствует `v2/TurnStartResponse.json` → сохранить `result.turn.id`.
  5. Читать уведомления до `method == "turn/completed"` (`v2/TurnCompletedNotification.json`) с `params.threadId == thread_id`, `params.turn.id == turn_id` и `params.turn.status == "completed"`; при отмене отправить `turn/interrupt` и дождаться как RPC-ответа, так и `turn/completed` со `status == "interrupted"`.
  6. **Важно по `prober.rs` (`account/rateLimits/read` в `codex 0.172.0`):** ответ соответствует `v2/GetAccountRateLimitsResponse.json` (`{accountId, ordinaryUsageAllowed, rateLimits: {limitId, planType, primary, secondary}, rateLimitsByLimitId}`), где `resetsAt` — **числовой Unix timestamp в секундах или `null`**, а `ordinaryUsageAllowed == None` не интерпретируется как восстановление!

### 3.5. Обычный streaming (чат без `SmetaValidator`)
Так как `embacle::metrics::MetricsProvider::complete_stream()` в `0.48.1` делегирует вызов без учёта токенов, обычный streaming чата ведёт собственный подсчёт токенов/длительности поверх `ChatStream` и записывает итоговую запись в `attempt_usage_log` при завершении потока. Для валидируемых смет потоковая выдача сырого текста запрещена (только progress SSE + 1 проверенный результат после `COMMIT`).

### 3.4. `claude.rs` (`claude 2.1.x`) & `gemini.rs`
- **`claude`:** проверять `json["permission_denials"]` (если непуст → `PermissionDenied`, даже при exit 0!), `json["is_error"] == true`, извлекать `usage.{input_tokens, cache_read_input_tokens, output_tokens}`. Не передавать `--bare`.
- **`gemini`:** `GEMINI_CLI_HOME` + `GEMINI_FORCE_FILE_STORAGE=true`, `.gemini/settings.json`, проверка JSON-выхода.

---

## 4. `WarmWorkerRegistry` (`warm_registry.rs`)
```rust
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WarmWorkerKey {
    pub tenant_id: TenantId,
    pub job_id: JobId,
    pub account_id: AccountId,
    pub auth_generation: i64,
    pub provider: ProviderKind,
    pub model: String,
    pub effective_preset_hash: String,
    pub schema_hash: Option<String>,
    pub tool_policy_hash: String,
}
```
- Хранит `DashMap<WarmWorkerKey, Arc<tokio::sync::Mutex<WarmWorkerEntry>>>`.
- `WarmWorkerEntry` владеет `ManagedChild` + `LeaseHeartbeatHandle` (пока worker жив, аренда продлевается!).
- Методы: `get_or_spawn(key, ...)`, `evict_and_kill(&key)`, `evict_job(job_id)`, `reap_idle_expired(now)`, `shutdown_all()`.
- Любой сбой turn (`Timeout`, `UnknownOutcome`, `Cancelled`, `ProcessFault`) немедленно вызывает `evict_and_kill(&key)`.

---

## 5. `prober.rs` (калибровка квот — сериализована через `account_leases` с `lease_purpose = 'probe'`!)
- Вызывается **только** по ручному запросу Admin API либо если `account.allow_background_probe == true` и прошло ≥ 45 мин при наличии ненулевого `estimated_delta`.
- **Обязательное владение профилем:** перед запуском `prober` захватывает `account_leases` (`lease_purpose = 'probe'`, `slot = 0`) и освобождает его после подтверждённой остановки дочернего процесса/cgroup.
- **Codex (`codex-cli 0.172.0`):** `codex app-server --listen stdio://` → `initialize` → `initialized` → `{"jsonrpc":"2.0","id":4,"method":"account/rateLimits/read","params":{}}` с таймаутом `probe_rpc_timeout_secs` (≥ 8 с). Парсить `result.rateLimits` (`primary`, `secondary`) и `result.rateLimitsByLimitId`; классифицировать окна строго по `windowDurationMins` (`300` → 5ч, `10080` → 7д), `resetsAt` — Unix timestamp в секундах (`Option<i64>`), проверять `ordinaryUsageAllowed`.
- **Agy:** `AGY_CLI_DISABLE_AUTO_UPDATE=true agy -p "/usage" --output-format json < /dev/null` → парсинг `command.data.groups[].buckets[]` (`remaining_fraction` → `used_fraction = 1.0 - remaining_fraction`, `reset_time`).

---

## 6. `HttpFallbackContextBuilder` (`http_context.rs`)
- Вызывается **только** если `allow_paid_fallback && allow_external_egress && !requires_local_tools && !requires_raw_pdf_vision`.
- Собирает `ChatRequest`:
  1. `ChatMessage::system(compiled_system_prompt)` (стабильный префикс для кэширования).
  2. `ChatMessage::user(...)` с `task_instructions.md`, `manifest.json` и содержимым файлов из `/workspace/normalized/` с точными координатами `sheet/cell`.
  3. Проверяет оценку токенов (`total_chars / 3 <= route.max_context_tokens * 85 / 100`); при превышении — возвращает `RunnerError::context_length(...)` (не шлёт обрезанную смету!).
  4. Если есть `schema_path`, устанавливает `ResponseFormat::JsonSchema { name, schema }`.
