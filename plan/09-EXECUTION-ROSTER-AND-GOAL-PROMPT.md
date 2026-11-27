# 09 — Назначение исполнителей, ревьюеров и `/goal`-промпт для Gemini 4 Hydrogen

Документ задаёт распределение ролей между моделями при автономной реализации пакета **`agenthub`** по плану `plan/` и содержит готовый `/goal`-промпт для запуска **Gemini 4 Hydrogen** в роли супервизора/оркестратора.

---

## 1. Распределение ролей и матрица моделей

**Непреложное правило качества:** модель-исполнитель фазы **НИКОГДА** не ревьюит собственный код. После прохождения локальных `cargo fmt` / `clippy` / `test` каждую фазу принимает независимый ревьюер (`Gemini 4 Neon` или `GPT-6.2-Astra`), а **Gemini 4 Hydrogen** контролирует соблюдение гейтов, последовательность фаз и закрытие всех замечаний. **Правило эскалации:** если на фазе `gpt-6.2-sol` (фазы 0, 1, 5 или 6) исправление эскалировано на `gpt-6.2-astra`, то независимым гейтовым ревьюером этой фазы **обязательно** становится **`Gemini 4 Neon`** (Astra больше не может ревьюить код, который она сама правила!).

| Роль / Фаза | Область работы | Исполнитель (`codex`) | Усилие (`effort`) | Независимый ревьюер | Гейт перехода |
|---|---|---|---|---|---|
| **Супервизор (`/goal`)** | Контроль фаз, запуск исполнителей и ревьюеров, проверка гейтов, эскалация | **Gemini 4 Hydrogen** (`gemini-4-hydrogen`) | `high` | — | Управляет циклом до `<!-- GOAL_COMPLETE -->` |
| **Фаза 0** | Cargo Workspace, `Cargo.lock`, `rust-toolchain.toml` (`1.99.1`), конфиги, seed-пресеты, compile smoke tests | `gpt-6.2-sol` | `medium` | **Gemini 4 Neon** (`high`) | `cargo check/clippy/test`, типизированный разбор всех TOML |
| **Фаза 1** | `agenthub-core`: IDs, модели, `EligibilityMatrix`, PAMWS, `PresetCompiler`, `ResponseValidator`, ошибки | `gpt-6.2-sol` | `high` | **GPT-6.2-Astra** (`high`) | Unit-тесты PAMWS/Eligibility/PresetCompiler/allowlist |
| **Фаза 2** | `agenthub-db`: миграции PostgreSQL 17, `clock_timestamp()` fencing, `account_leases`, `job -> account` TX, квоты, outbox | `gpt-6.2-astra` | `high` | **Gemini 4 Neon** (`high`) | Интеграционные тесты PG17 (fencing, `SKIP LOCKED`, `AlreadyPublished`, recovery) |
| **Фаза 3** | `agenthub-sandbox` + `agenthub-auth`: 4 профиля `bwrap`, cgroup v2, preflight (`doc_read` negative), OAuth/loopback/PTY + OSC | `gpt-6.2-astra` | `high` | **Gemini 4 Neon** (`high`) | Linux `bwrap`-тесты, preflight, loopback SSRF/state, OSC filter |
| **Фаза 4** | `agenthub-runners`: `embacle =0.48.1`, `PoolTierProvider`, `HttpFallbackTier`, `WarmWorkerRegistry`, `SmetaRepairExecutor`, `codex 0.172.0` RPC | `gpt-6.2-astra` | `high` | **Gemini 4 Neon** (`high`) | Контрактные тесты 4 CLI на `mock_cli_harness.sh` + фикстурах |
| **Фаза 5** | `agenthub-ingest`: `ingest-worker`, ZIP/OLE/XML/XXE лимиты, `calamine =0.26.1` + raw XML decimal, `SmetaValidator` (`rust_decimal`) + совместный repair тест | `gpt-6.2-sol` | `high` | **GPT-6.2-Astra** (`high`) | ZIP-bomb/XXE/path-traversal, Excel/GGE, `EstimateSourceIndex`, repair E2E |
| **Фаза 6** | `agenthub-server` + `deploy/`: API/SSE/MCP/Admin UI/WS, `WebhookOutboxWorker` + SSRF, `SIGTERM`, Nginx/Docker/systemd/OCR | `gpt-6.2-sol` | `high` | **Двойное ревью: Gemini 4 Neon (`high`) + GPT-6.2-Astra (`high`)** | Все `S1..S20`, `cargo test --workspace`, `docker compose config` |

### Почему именно такая раскладка
- **`gpt-6.2-sol`** (быстрый, экономный и точный кодер) закрывает объёмные, но чётко специфицированные фазы: каркас (0), чистое ядро (1), парсеры/валидатор (5) и HTTP/Admin/deploy-слой (6).
- **`gpt-6.2-astra`** (максимальная глубина рассуждений) пишет три самых критичных для отказоустойчивости и безопасности слоя: PostgreSQL fencing (2), Linux `bwrap`/cgroup/OAuth (3) и `embacle`/раннеры/repair (4) — а также выступает главным security/concurrency-ревьюером для фаз `gpt-6.2-sol` (1, 5, 6).
- **`Gemini 4 Neon`** обеспечивает независимую вторую перспективу и архитектурный/интеграционный аудит на всех фазах, написанных `gpt-6.2-astra` (2, 3, 4), а также на стыках (0, 6).
- **`Gemini 4 Hydrogen`** — идеальный дешёвый и быстрый супервизор для долгого `/goal`-цикла: держит состояние фаз, проверяет реальный вывод `cargo test`/`clippy`, запускает `codex` и `agy` с правильными моделями и не позволяет перепрыгивать гейты.

---

## 2. Шаблоны команд для супервизора (Gemini 4 Hydrogen)

### Вызов исполнителя Codex (`gpt-6.2-sol` или `gpt-6.2-astra`)
```bash
codex -a never exec \
  -s workspace-write \
  -m <gpt-6.2-sol|gpt-6.2-astra> \
  -c 'model_reasoning_effort="<medium|high>"' \
  --ephemeral \
  -C /home/vostrikov/projects/packages/agenthub \
  "<инструкция на конкретную фазу N со ссылками на plan/phases/phase-0N-*.md, plan/specs/* и plan/examples/*>" < /dev/null
```

### Вызов независимого ревьюера GPT-6.2-Astra (read-only)
```bash
codex -a never exec \
  -s read-only \
  -m gpt-6.2-astra \
  -c 'model_reasoning_effort="high"' \
  --ephemeral \
  -C /home/vostrikov/projects/packages/agenthub \
  "<инструкция на жёсткое ревью фазы N против plan/specs/* и ARCHITECTURE.md; вердикт APPROVED или NEEDS_FIXES>" < /dev/null
```

### Вызов независимого ревьюера Gemini 4 Neon (read-only)
```bash
AGY_CLI_DISABLE_AUTO_UPDATE=true agy \
  -p "<инструкция на архитектурное и контрактное ревью фазы N против plan/specs/* и ARCHITECTURE.md; вердикт APPROVED или NEEDS_FIXES>" \
  --model gemini-4-neon \
  --effort high \
  --mode plan \
  --output-format text \
  --disable-slash-commands \
  --add-dir /home/vostrikov/projects/packages/agenthub < /dev/null
```

---

## 3. Готовый `/goal`-промпт для Gemini 4 Hydrogen (скопировать и запустить)

```text
/goal Ты — супервизор и технический координатор автономной реализации Rust-пакета `agenthub` в каталоге `/home/vostrikov/projects/packages/agenthub`.

Твоя задача — последовательно провести проект от Фазы 0 до Фазы 6 строго по плану в `plan/` и архитектуре в `ARCHITECTURE.md`, НЕ писать крупные объёмы кода вручную вместо назначенных исполнителей, а дирижировать исполнителями (`gpt-6.2-sol`, `gpt-6.2-astra`), независимыми ревьюерами (`Gemini 4 Neon`, `GPT-6.2-Astra`) и жёстко верифицировать приёмочные гейты каждой фазы.

Обязательные входные документы (прочитай в первую очередь):
- `ARCHITECTURE.md`
- `plan/README.md`
- `plan/00-MASTER-PLAN.md`
- `plan/09-EXECUTION-ROSTER-AND-GOAL-PROMPT.md`

Распределение исполнителей и ревьюеров (строго соблюдать, исполнитель != ревьюер):
- Фаза 0 (`plan/phases/phase-00-workspace-scaffold.md`): исполнитель `codex -m gpt-6.2-sol` (`effort=medium`), ревьюер `agy --model gemini-4-neon` (`effort=high`).
- Фаза 1 (`plan/phases/phase-01-core-domain.md`): исполнитель `codex -m gpt-6.2-sol` (`effort=high`), ревьюер `codex -s read-only -m gpt-6.2-astra` (`effort=high`).
- Фаза 2 (`plan/phases/phase-02-postgres-leases.md`): исполнитель `codex -m gpt-6.2-astra` (`effort=high`), ревьюер `agy --model gemini-4-neon` (`effort=high`).
- Фаза 3 (`plan/phases/phase-03-sandbox-and-auth.md`): исполнитель `codex -m gpt-6.2-astra` (`effort=high`), ревьюер `agy --model gemini-4-neon` (`effort=high`).
- Фаза 4 (`plan/phases/phase-04-runners-and-embacle.md`): исполнитель `codex -m gpt-6.2-astra` (`effort=high`), ревьюер `agy --model gemini-4-neon` (`effort=high`).
- Фаза 5 (`plan/phases/phase-05-ingest-and-smeta.md`): исполнитель `codex -m gpt-6.2-sol` (`effort=high`), ревьюер `codex -s read-only -m gpt-6.2-astra` (`effort=high`).
- Фаза 6 (`plan/phases/phase-06-server-api-deploy.md`): исполнитель `codex -m gpt-6.2-sol` (`effort=high`), финальное двойное ревью: `agy --model gemini-4-neon` (`effort=high`) И `codex -s read-only -m gpt-6.2-astra` (`effort=high`).

Протокол ведения каждой фазы N (0..6):
1. Прочитай `plan/phases/phase-0N-*.md` и связанные `plan/specs/*` и `plan/examples/*`.
2. Запусти назначенного исполнителя через `codex -a never exec -s workspace-write -m <model> -c 'model_reasoning_effort="<effort>"' --ephemeral ... < /dev/null`, передав ему точные пути к файлам фазы, спецификаций и примеров.
3. После завершения исполнителя САМ выполни команды гейта фазы (`cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test ...`; начиная с Фазы 2 — подними тестовый PostgreSQL 17 в Docker/локально и прогони интеграционные тесты с `TEST_DATABASE_URL`). Если хоть один тест/линт упал — верни конкретный вывод ошибок исполнителю на исправление (до 3 итераций; при зацикливании на `gpt-6.2-sol` эскалируй фикс на `gpt-6.2-astra`, но тогда в шаге 4 **обязательно переназначь** независимого ревьюера этой фазы на `agy --model gemini-4-neon --effort high --mode plan`, чтобы Astra не ревьюила собственный фикс!).
4. Только когда все локальные тесты и clippy фазы зелёные — запусти независимого ревьюера (в режиме `read-only` / `--mode plan`, строго соблюдая `исполнитель/эскалированный-автор != ревьюер`: на фазах 1 и 5 при эскалации на Astra ревью проводит `Gemini 4 Neon`, на фазе 6 при эскалации на Astra гейтовый ревью проводит `Gemini 4 Neon`) с требованием проверить код фазы против `ARCHITECTURE.md`, `plan/specs/*` и матрицы безопасности `S1..S20` (`plan/specs/08-testing-and-verification.md`) и выдать вердикт `APPROVED` или `NEEDS_FIXES`.
5. При вердикте `NEEDS_FIXES` — передай список дефектов исполнителю, заново прогони тесты и повторно получи `APPROVED` от ревьюера.
6. После `APPROVED` фазы N — зафиксируй чистый git commit (`feat(phase-0N): ...`) и переходи к фазе N+1.

Непреложные инварианты (отклоняй любой код, нарушающий хотя бы один):
- Никаких `--dangerously-skip-permissions`, никакого `sh -c` в `bwrap`, никакого `--ignore-user-config` у `codex`, никакого `--bare` у `claude`, никакого `unwrap()`/`expect()` в production-коде.
- `/workspace` строго `--ro-bind`, `/out` отдельно, `/scratch` квотирован `--size --tmpfs`, `$HOME` одноразовый.
- `account_leases` с `clock_timestamp()` после `SELECT ... FOR UPDATE`, единая сериализация `work/login/refresh/probe`, `dispatched_at`, защита `UNKNOWN_OUTCOME`, идемпотентный `AlreadyPublished`.
- `embacle = "=0.48.1"`, `calamine = "=0.26.1"`, `rust-toolchain = "1.99.1"`, `embacle::http_api=warn`, `embacle::vendor_log=error`, `HttpFallbackTier` с уникальным `route_name`, `SmetaValidator` на `rust_decimal` + `checked_*` + `EstimateSourceIndex`.

Условие завершения (только тогда выводи `<!-- GOAL_COMPLETE -->`):
- Все фазы 0..6 завершены, закоммичены и получили `APPROVED` от независимого ревьюера (включая финальное двойное ревью Neon + Astra на Фазе 6; если фикс Фазы 6 был эскалирован с `gpt-6.2-sol` на `gpt-6.2-astra`, требование подписи Astra снимается, и обязательным финальным гейтом является `APPROVED` от независимого ревьюера `Gemini 4 Neon` — правило `автор/эскалированный-автор != ревьюер` не нарушается никогда).
- Выполнены и зелёные: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, полный `cargo test --workspace` (включая все `S1..S20`), и `docker compose -f deploy/docker-compose.yml --profile ocr config --quiet`.
- В итоговом отчёте укажи таблицу статусов фаз 0..6, коммиты, сводку тестов, факты эскалаций (если были) и вердикты независимых ревьюеров по каждой фазе.
```
