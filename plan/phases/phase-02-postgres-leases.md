# Фаза 2 — Слой PostgreSQL 17, fencing `account_leases` и транзакционный outbox (`agenthub-db`)

**Цель фазы:** реализовать SQL-миграции и репозиторий `sqlx`, обеспечивающие строгий fencing владения профилями (`account_leases` + `generation`), неизменяемый журнал расхода квот (`attempt_usage_log` + защита от затирания запоздалыми пробами), идемпотентность задач, webhook outbox и восстановление после падений.

**Опорные спецификации и примеры:**
- [specs/02-database-and-leases.md](../specs/02-database-and-leases.md)
- [examples/migrations/0001_init_accounts_and_leases.sql](../examples/migrations/0001_init_accounts_and_leases.sql)
- [examples/migrations/0002_presets_jobs_clients_outbox.sql](../examples/migrations/0002_presets_jobs_clients_outbox.sql)

---

## Задачи фазы

1. **SQL-миграции (`migrations/`):**
   - `0001_init_accounts_and_leases.sql`: таблицы `cli_accounts`, `account_leases` (с частичным уникальным индексом `uq_account_leases_active_slot ON account_leases (account_id, slot) WHERE state IN ('ACTIVE', 'RECLAIMING')`), `account_quota_windows`, `attempt_usage_log`, `auth_sessions`.
   - `0002_presets_jobs_clients_outbox.sql`: таблицы `api_clients`, `agent_presets`, `execution_jobs` (с уникальным ключом `(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`), `execution_attempts`, `webhook_endpoints`, `webhook_outbox`, `ws_tickets`.
   - Загрузка миграций через `sqlx::migrate!("../../migrations")`.
2. **`crates/agenthub-db/src/lease.rs` (критический модуль fencing с `clock_timestamp()` и `lock_timeout`):**
   - `acquire_job_and_account_lease(params) -> Result<AcquiredLease, DbError>`:
     - Единая короткая транзакция (`SET LOCAL lock_timeout = '2s'`), фиксированный порядок блокировок **`execution_jobs` → `cli_accounts`**, проверка статуса/узла/отмены/deadline задачи, повторная проверка `EligibilityMatrix` и квот, инкремент `job_generation` и `lease_generation`, вставка `account_leases` (`lease_purpose = 'work'`, `slot = 0`) и первой `execution_attempts` (`lease_id`). Единый `account_leases` также сериализует `login`, `refresh` и `probe` на том же `(account_id, slot = 0)`!
   - `mark_attempt_dispatched(attempt_id)` — фиксирует `dispatched_at = clock_timestamp()` до отправки запроса провайдеру.
   - `heartbeat_lease(lease_id, owner_instance, generation, extend_ttl)` — проверяет `clock_timestamp() < expires_at` ПОСЛЕ получения блокировки.
   - `finalize_attempt_and_publish(params) -> Result<FinalizeOutcome, DbError>`:
     - Сначала проверяет идемпотентность (`winning_attempt_id == attempt_id` → `AlreadyPublished`).
     - Затем закрывает `account_leases` с тем же fencing (`id, owner_instance, generation, state = 'ACTIVE' AND clock_timestamp() < expires_at`); при 0 строк → `ROLLBACK` и `LeaseLost`.
     - В той же транзакции обновляет `execution_attempts`, вставляет `attempt_usage_log`, переводит `execution_jobs` (защищая `UNKNOWN_OUTCOME` от перезаписи!) и вставляет записи `webhook_outbox` для всех enabled endpoints `tenant_id` с 3-польным payload `{event_id, job_id, status}`.
   - `finalize_job_without_cli_lease(params)` — отдельная финализация по `(job_id, owner_instance, job_generation)` для платного HTTP-резерва, ошибки ingest и отмены `QUEUED`-задачи.
   - `mark_expired_leases_reclaiming(node_id)` и `complete_lease_reclaim(lease_id, generation)` — перевод просроченных (`work`/`login`/`refresh`/`probe`) в `RECLAIMING`, классификация по `dispatched_at` (`FAILED_ORPHANED` vs `UNKNOWN_OUTCOME`), освобождение слота только после пустого `cgroup.procs`.
3. **`crates/agenthub-db/src/quotas.rs`:**
   - Единый порядок блокировок `(account_id, model_group, window_seconds)` по возрастанию `window_seconds` (`18000` → `604800`), `attempt_usage_log` с `UNIQUE (attempt_id, call_index)` и отдельными `estimated_5h_delta`/`estimated_7d_delta`, `apply_probe_snapshot` с `probed_at > last_probed_at`, `apply_quota_cooldown` по `account_quota_windows.quota_scope_id`.
4. **`crates/agenthub-db/src/jobs.rs`, `presets.rs`, `accounts.rs`, `clients.rs`, `outbox.rs`, `ws_tickets.rs`, `uploaded_files.rs`:**
   - `agent_presets` версионируется по PK `(slug, version)` — обновление создаёт `version + 1`.
   - `outbox.rs`: атомарный claim `PENDING` / просроченных `DELIVERING` в `DELIVERING` (`FOR UPDATE OF o SKIP LOCKED` с `claim_expires_at`, без удержания блокировки на сетевом вызове!).
   - `uploaded_files.rs`: долговечный реестр для `/v1/files` (владелец, узел, путь, SHA-256, TTL).

---

## Гейт приёмки фазы 2

Интеграционные тесты `cargo test -p agenthub-db` против реального PostgreSQL 17 (`TEST_DATABASE_URL`):
1. **1 `QUEUED` job + 2 свободных аккаунта** + 2 конкурирующих диспетчера → ровно 1 победитель, 1 attempt, 1 lease!
2. Конкурентный захват 1 аккаунта из 10 параллельных задач → ровно 1 победитель, 9 `LeaseConflict`; единая сериализация `work` против `login` и `probe` на `(account_id, slot=0)`.
3. Пересечение границы TTL под блокировкой (`clock_timestamp()`) → `heartbeat_lease` возвращает `false`, `finalize_attempt_and_publish` откатывается (`LeaseLost`) и **не создаёт** результат и `webhook_outbox`.
4. Повтор успешной финализации той же `winning_attempt_id` → идемпотентно `AlreadyPublished`.
5. Recovery: падение до `dispatched_at` → `FAILED_ORPHANED`; падение после `dispatched_at` → `UNKNOWN_OUTCOME` (защищён от перезаписи!).
6. Финализация без CLI lease (HTTP fallback, ошибка ingest, гонка `cancel` vs `commit`) + доставка outbox двум endpoints одного `tenant_id`.
7. Запоздалая квотная проба не затирает более свежий `attempt_usage_log`; идемпотентность `execution_jobs` (`200`/`409`); атомарный `ws_tickets` redeem.
8. `cargo clippy -p agenthub-db --all-targets -- -D warnings` — 0 предупреждений.
