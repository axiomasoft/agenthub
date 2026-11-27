# Фаза 0 — Инициализация Cargo Workspace, фиксация зависимостей и каркас конфигурации

**Цель фазы:** создать собирающийся Cargo Workspace `agenthub` из 7 крейтов с зафиксированным `Cargo.lock`, единым `rust-toolchain.toml`, стартовыми конфигами и seed-пресетами, а также проверить совместимость точных API `embacle 0.48.1` и `calamine` на уровне компилятора до написания бизнес-логики.

**Опорные спецификации и примеры:**
- [specs/01-workspace-and-core.md](../specs/01-workspace-and-core.md)
- [examples/Cargo.workspace.toml](../examples/Cargo.workspace.toml)
- [examples/config/agenthub.example.toml](../examples/config/agenthub.example.toml)
- [examples/config/seed_presets/](../examples/config/seed_presets/)

---

## Задачи фазы

1. **Создать корневой каркас репозитория:**
   - `Cargo.toml` (скопировать из [examples/Cargo.workspace.toml](../examples/Cargo.workspace.toml), где зафиксированы `embacle = "=0.48.1"`, `calamine = "=0.26.1"` и `[workspace.lints]`).
   - `rust-toolchain.toml` с точной фиксацией `channel = "1.99.1"` (без плавающего `"stable"`!).
   - `.gitignore` (`/target`, `.env`, `var/`, `*.local.toml`).
   - `config/agenthub.example.toml`, `config/seed_presets/{smeta-auditor-421pr.toml, ks2-contract-matcher.toml, code-architect.toml}`, `config/schemas/smeta_audit_result.v1.schema.json`, `config/skills/minstroy-421pr-rules/SKILL.md`.
2. **Создать 7 крейтов (каждый наследует `version/edition/rust-version/license/lints` из workspace!):**
   - `crates/agenthub-core`
   - `crates/agenthub-db`
   - `crates/agenthub-sandbox`
   - `crates/agenthub-runners`
   - `crates/agenthub-auth`
   - `crates/agenthub-ingest`
   - `crates/agenthub-server`
3. **Проверить compile-time smoke tests и типизированную загрузку конфигов:**
   - В `agenthub-core`: тест десериализации `config/agenthub.example.toml` и всех 3 `config/seed_presets/*.toml` в реальные Rust-структуры с проверкой непустого `system_prompt`, `methodology_config` и всех лимитов!
   - В `agenthub-runners`: compile-check импорта `embacle 0.48.1` (`LlmProvider`, `ChatRequest`, `ChatResponse`, `RunnerError`, `ErrorKind`, `TokenUsage`, `ResponseFormat`, `FallbackProvider`, `ResponsePolicy`, `FallThrough`, `QuotaCooldowns`, `MetricsProvider`, `Guardrail`, `OpenAiCompatibleConfig`, `OpenAiCompatibleProvider`).
   - В `agenthub-ingest`: compile-check `calamine =0.26.1` (`Xlsx`, `Xls`, `Xlsb`, `Reader`, `load_merged_regions`, `merged_regions_by_sheet`, `worksheet_merge_cells`, `worksheet_formula`).
4. **Сгенерировать и зафиксировать `Cargo.lock`.**

---

## Гейт приёмки фазы 0

```bash
cargo check --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

**Критерий перехода к Фазе 1:** все 4 команды завершаются с кодом `0`, `Cargo.lock` создан, все 7 крейтов соблюдают ациклический граф зависимостей из [00-MASTER-PLAN.md](../00-MASTER-PLAN.md).
