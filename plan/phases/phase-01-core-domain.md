# Фаза 1 — Доменное ядро (`agenthub-core`)

**Цель фазы:** реализовать чистую доменную модель, матрицу допуска `EligibilityMatrix`, математику планировщика (concurrency + fair tenant queue + настраиваемые веса PAMWS), 4-уровневый `PresetCompiler` со строгим allowlist и таксономию ошибок без каких-либо зависимостей от сети, БД или ОС.

**Опорные спецификации и примеры:**
- [specs/01-workspace-and-core.md](../specs/01-workspace-and-core.md)
- [examples/rust/pamws_scheduler.rs](../examples/rust/pamws_scheduler.rs)
- [examples/schemas/manifest.v1.schema.json](../examples/schemas/manifest.v1.schema.json)
- [examples/config/seed_presets/](../examples/config/seed_presets/)

---

## Задачи фазы

1. **`crates/agenthub-core/src/errors.rs`:**
   - Реализовать `DomainError` (`thiserror::Error`) с чётким разделением:
     - ошибки клиента/политики (`InvalidRequest`, `PolicyDenied`, `QuotaBudgetExceeded`, `IdempotencyConflict`, `UnsupportedParameter`),
     - ошибки маршрута/пула (`NoEligibleRoute`, `PoolBusy`, `QuotaExhausted { retry_after_secs }`, `AuthRequired`, `NodeUnavailable`),
     - ошибки исполнения (`Timeout`, `Cancelled`, `LeaseLost`, `UnknownOutcome`, `SandboxFault`, `ValidationFailed { violations }`),
     - внутренние ошибки (`StorageFault`, `Internal`).
   - Добавить классификаторы `is_client_error()`, `may_fallback_to_next_tier()`, `may_failover_within_cli_pool()` — гарантирующие, что `StorageFault`, `LeaseLost`, `PolicyDenied`, `Cancelled`, `UnknownOutcome`, `ValidationFailed` **никогда** не проваливаются в платный HTTP-резерв.
2. **`crates/agenthub-core/src/models.rs`:**
   - Структуры `TenantId`, `JobId`, `AttemptId`, `AccountId`, `LeaseId`, `ProviderKind` (`Agy`, `Codex`, `Claude`, `Gemini`, `OpenAiCompatible`), `ContractTier` (`PersonalSubscription`, `WorkspaceEnterprise`, `ApiKeyPaid`, `LocalSelfHosted`), `SandboxPolicy` (`DocRead`, `WorkspaceCompute`), `ReasoningEffort` (`Low`, `Medium`, `High`, `XHigh`, `Max`).
   - `AccountPolicy` и `EligibilityMatrix` (поля: `provider`, `contract_tier`, `owner_tenant_id`, `allowed_tenants`, `allow_auto_failover_on_429`, `allow_background_probe`, `allow_external_data_egress`, `quota_scope_id`, `allowed_models`, `denied_models`, `max_concurrency`).
   - `JobContext` (владелец `tenant_id`, `job_id`, `preset_slug`, `preset_version`, `snapshot_dir`, `snapshot_sha256`, `schema_path`, `routing_policy`, `session_affinity`, `deadline_at`, `max_cost_usd`, `allow_external_egress`, `idempotency_key`).
   - `QuotaWindowState` (`Unknown`, `NotApplicable`, `Active { used_fraction, resets_at, window_seconds, window_generation, probed_at }`) и `QuotaSnapshot`.
3. **`crates/agenthub-core/src/eligibility.rs`:**
   - Функция `evaluate_candidate(account, account_model_group_quota_scope, job_ctx, target_model, current_node_id, failover_ctx: Option<&FailoverContext>) -> Result<(), PolicyDenyReason>`:
     - проверяет права `tenant_id` (`owner_tenant_id` или `allowed_tenants`),
     - при `Some(failover_ctx)` требует `origin_allow_auto_failover_on_429 == true` **И** `account.allow_auto_failover_on_429 == true` **И** независимый `account_model_group_quota_scope` (отсутствует в `exhausted_quota_scopes`),
     - при `job_ctx.routing_policy.allow_external_egress == false` допускает **только** `ContractTier::LocalSelfHosted` (облачные CLI также шлют данные наружу!),
     - проверяет разрешённость модели (`allowed_models` / `denied_models`) и соответствие возможностей (`requires_local_tools`, `requires_raw_pdf_vision`).
4. **`crates/agenthub-core/src/validation.rs`:**
   - Определить трейт `pub trait ResponseValidator: Send + Sync { fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>>; }` (разрывает циклическую зависимость Phase 4 ↔ Phase 5!).
4. **`crates/agenthub-core/src/pamws.rs`:**
   - Реализовать `SchedulerConfig` (`max_5h_utilization = 0.94`, `max_7d_utilization = 0.96`, `weight_7d = 0.65`, `weight_5h = 0.35`, `urgency_cap = 3.5`, `beta_warm = 1.0` по умолчанию с возможностью калибровки до `1.20` после замеров, `min_tau_7d = 0.02`, `min_tau_5h = 0.05`).
   - Реализовать точное различение `QuotaWindowState::Unknown` (консервативный дефолт или штраф), `NotApplicable` (исключается из `min(R_5h, R_7d)` — например, Pro-тариф без 5ч окна использует только 7д окно), `Active`.
   - Реализовать `score_account(...)` и `rank_candidates(...)` (включая tie-breaker по `last_dispatched_at` и справедливость очереди `fair_tenant_order`).
5. **`crates/agenthub-core/src/preset_compiler.rs`:**
   - 4-уровневое слияние (`AccountPolicy` → `AgentPreset` → `TenantContext` → `PerRequestOverrides`).
   - Строгий allowlist для `PerRequestOverrides`: разрешены только `instructions`, `reasoning_effort` (не выше потолка пресета/аккаунта), `json_schema` (проверяется запрет внешнего `$ref` и требование root `"type": "object"`), `routing_hint` (в пределах разрешённых маршрутов). Попытка переопределить `sandbox_policy`, `allowed_tools`, `mcp_servers`, `skills`, `allow_external_egress` или `max_cost_usd` вверх → `DomainError::PolicyDenied`.
   - Компиляция нативных артефактов для всех 4 CLI:
     - `agy`: `.agents/agents/preset/agent.md` (валидация белого списка инструментов `["view_file", "grep_search", "replace_file_content", "run_command"]`, причём в `DocRead` строго `["view_file", "grep_search"]` — **никакого `run_command`**!), `AGENTS.md`, `task_instructions.md`, флаги без `--dangerously-skip-permissions`.
     - `codex`: `AGENTS.override.md`, `system_prompt.md`, `task_instructions.md`, флаги `-a never exec --sandbox read-only` (или `workspace-write` + `-c sandbox_workspace_write.network_access=false`), `-c model_instructions_file=...`, `-c model_reasoning_effort=...`, `-o /out/result.json`.
     - `claude`: `system_prompt.md`, `task_instructions.md`, `--append-system-prompt`, `--permission-mode plan` (в `DocRead` с `--restricted` / `--tools "Read,Grep"` — без `Bash`!), `--permission-prompts none`, `--no-session-persistence`, `--json-schema`, без `--bare` (чтобы не сломать OAuth).
     - `gemini`: `.gemini/system.md`, `.gemini/memory.md`, `task_instructions.md`, `--approval-mode=plan`.
   - Вычисление детерминированного SHA-256 `effective_preset_hash` и `tool_policy_hash` для ключа `WarmWorkerRegistry`.

---

## Гейт приёмки фазы 1

- `cargo test -p agenthub-core` покрывает:
  - Все ветки `EligibilityMatrix` (личный тариф запрещает 429-failover, чужой tenant отклонён, запрет внешнего egress отсекает HTTP-эшелон).
  - Математику PAMWS: граничные пороги 0.94/0.96, `NotApplicable` 5h окна, `Unknown` окна, делители `τ_7d`/`τ_5h` с клампингом 0.02/0.05, приоритет `soonest-reset`, сохранение детерминизма.
  - `PresetCompiler` для всех 4 CLI: запрет shell/exec инструментов в `DocRead`, отклонение неизвестного имени инструмента для `agy`, отклонение запрещённых per-request overrides, отклонение JSON Schema без `"type": "object"` или с внешним `$ref`, стабильность хешей.
- `cargo clippy -p agenthub-core --all-targets -- -D warnings` — 0 предупреждений.
