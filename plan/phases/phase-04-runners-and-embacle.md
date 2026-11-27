# Фаза 4 — Раннеры официальных CLI, интеграция `embacle 0.48.1`, `WarmWorkerRegistry` и цикл ремонта (`agenthub-runners`)

**Цель фазы:** реализовать адаптеры официальных CLI (`agy`, `codex`, `claude`, `gemini`) с версионированными контрактами и воспроизводимыми wire-фикстурами, фабрику per-job `LlmProvider` вокруг `embacle 0.48.1`, `PoolTierProvider`, `HttpFallbackContextBuilder`, `WarmWorkerRegistry` (строго в рамках одного `job_id`), `prober` и `SmetaRepairExecutor`.

**Опорные спецификации и примеры:**
- [specs/05-runners-and-embacle.md](../specs/05-runners-and-embacle.md)
- [examples/rust/embacle_integration.rs](../examples/rust/embacle_integration.rs)
- [examples/fixtures/](../examples/fixtures/)
- [examples/mock_cli/mock_cli_harness.sh](../examples/mock_cli/mock_cli_harness.sh)

---

## Задачи фазы

1. **Адаптеры официальных CLI (все аргументы формируются единым `PresetCompiler`, запуск строго внутри `agenthub-sandbox`):**
   - `agy.rs` (контракт `agy 1.5.x`):
     - Холодный режим: `agy -p "<short_bootstrap>" --agent <preset> --model <slug> --effort <level> --output-format json --json-schema /workspace/schema.json --mode <plan|auto> --sandbox --disable-slash-commands --add-dir /workspace --print-timeout <remaining_secs>s` со `Stdio::null()` на stdin (без `--dangerously-skip-permissions`!).
     - Строгий парсер ответа: проверять **одновременно** `status == "SUCCESS"` **И** отсутствие `finished_reason == "print_timeout"` (exit 0 при таймауте — известная ловушка!), извлекать `.structured_output` (если задана схема) и `.usage` (`input_tokens`, `cache_read_tokens`, `output_tokens`, `thinking_tokens`).
     - Классификация ошибок: exit code `3` или `AGY_ERROR` с `RESOURCE_EXHAUSTED` / `429` → `QuotaRefusal` (с `quota_scope_id` пары `(account_id, model_group)`); auth ошибки → `AuthExpired`; обрыв stdout/EOF после отправки → `UnknownOutcome`.
     - Тёплый режим (только в рамках того же `job_id`, например repair-ход): `agy --input-format stream-json --output-format stream-json --sandbox ...`, проверка финального события `result`, устойчивость к усечённому NDJSON и EOF.
   - `codex.rs` (контракт `codex-cli 0.172.0`):
     - Холодный режим: `codex -a never exec --sandbox <read-only|workspace-write> --ephemeral --skip-git-repo-check --color never -m <slug> -c 'model_reasoning_effort="..."' -c 'model_instructions_file="/workspace/system_prompt.md"' --json --output-schema /workspace/schema.json -o /out/result.json "<short_bootstrap>"` со `Stdio::null()`. В `DocRead` обязательно `-c 'features.shell_tool=false'`; в `WorkspaceCompute` обязательно `-c 'sandbox_workspace_write.network_access=false'`. **НЕ передавать `--ignore-user-config`!** Чтение `/out/result.json` строго через `O_NOFOLLOW` с лимитом `max_result_artifact_bytes`.
     - Строгий парсер JSONL stdout: проверять отсутствие `{"type":"turn.failed"}` (при exit 0!), требовать `{"type":"turn.completed"}` с `usage` (`input_tokens`, `cached_input_tokens`, `output_tokens`), читать итоговый JSON из `/out/result.json`.
     - Тёплый режим (`codex app-server --listen stdio://`): верифицированный протокол `codex 0.172.0` (`initialize` → `codexHome`/`userAgent`, `initialized`, `thread/start`, `turn/start`, `turn/completed` с вложенным `params.turn.{id,status,items}`), отмена через `turn/interrupt`.
   - `claude.rs` (`claude 2.1.x`) и `gemini.rs`: проверка `.permission_denials` у `claude` (без `--bare`), `GEMINI_CLI_HOME` + `.gemini/settings.json` у `gemini`.
2. **`warm_registry.rs` (строго per-`job_id`!):**
   - Ключ: `WarmWorkerKey { tenant_id, job_id, account_id, auth_generation, provider, model, effective_preset_hash, schema_hash, tool_policy_hash }`.
   - На каждый worker — `tokio::sync::Mutex` (1 активный turn), удерживает единый `account_lease` между ходами; каждый ход создаёт отдельную строку `execution_attempts` с этим `lease_id`.
   - Немедленное уничтожение (до освобождения lease!) при завершении `job_id`, смене политики, истечении `idle_ttl`/`job_deadline` или неопределённом исходе turn.
3. **`prober.rs` (сериализован через `account_leases` с `lease_purpose = 'probe'`!):**
   - Вызывается только при `allow_background_probe == true` или вручную из Admin API.
   - Codex `0.172.0`: `account/rateLimits/read` → парсинг `rateLimits`/`rateLimitsByLimitId` с числовым `resetsAt` (`Option<i64>`) и `ordinaryUsageAllowed`.
   - Agy: `agy -p "/usage" --output-format json < /dev/null`.
4. **`pool_tier.rs`, `http_context.rs`, `repair.rs`, `orchestrator.rs` (интеграция `embacle =0.48.1`):**
   - Каждый элемент `[[http_fallbacks]]` оборачивается в `HttpFallbackTier` с уникальным `&'static str` из `name()` (устраняет коллизию `"local"`!), `HttpFallbackContextBuilder`, проверкой явной таблицы цен `http_pricing` (неизвестная цена → `PolicyDenied`!) и обязательным `SmetaRepairExecutor` + `MetricsProvider`.
   - После входа в ремонт (`turn > 0`) ЛЮБАЯ ошибка фиксируется в `JobAbortLatch` — провайдер/аккаунт не меняется посреди ремонта; каждый физический вызов (успешный и ошибочный) пишется в `ledger` без потерь.
   - Обычный streaming (не сметы) ведёт собственный учёт токенов поверх `ChatStream` (т.к. `MetricsProvider::complete_stream` в `0.48.1` делегирует без учёта).
   - **Разделение Phase 4 и Phase 5:** в Phase 4 `SmetaRepairExecutor` принимает трейт `Arc<dyn agenthub_core::validation::ResponseValidator>` и тестируется со `StubResponseValidator` (совместная приёмка с реальным `SmetaValidator` выполняется в Phase 5!).

---

## Гейт приёмки фазы 4

- `cargo test -p agenthub-runners` с [mock_cli_harness.sh](../examples/mock_cli/mock_cli_harness.sh) и фикстурами `plan/examples/fixtures/`:
  1. Все 4 адаптера (`agy`, `codex`, `claude`, `gemini`) проверены на 5+ исходах (`success`, `rate_limit`, `auth_error`, `print_timeout`/`turn_failed`/`permission_denial`, `eof_after_send -> UnknownOutcome`, `slow_cancel`).
  2. Сценарные warm-тесты `warm_agy_stream` и `warm_codex_app_server` (включая `turn/interrupt` и последовательность «битый ответ → ремонт на ходе 2» в одном процессе).
  3. 2 платных HTTP-резерва (`fallback_deepseek`, `fallback_openrouter`) имеют независимые ключи в `QuotaCooldowns`, проходят валидацию/ремонт через `HttpFallbackTier` и отклоняют модель без цены в `http_pricing`.
  4. Ошибка в середине ремонта (`turn > 0`) НЕ переключает маршрут; сбой БД/`LeaseLost` НЕ вызывает HTTP-резерв; `MetricsProvider` фиксирует каждый физический вызов без потерь.
- `cargo clippy -p agenthub-runners --all-targets -- -D warnings` — 0 предупреждений.
