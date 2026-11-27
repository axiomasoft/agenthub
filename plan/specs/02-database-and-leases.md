# Спецификация 02 — База данных PostgreSQL 17, fencing `account_leases` и квотный журнал (`agenthub-db`)

Полный DDL: [0001_init_accounts_and_leases.sql](../examples/migrations/0001_init_accounts_and_leases.sql) и [0002_presets_jobs_clients_outbox.sql](../examples/migrations/0002_presets_jobs_clients_outbox.sql).

---

## 1. ER-диаграмма всех 12 таблиц (Mermaid)

```mermaid
erDiagram
    cli_accounts ||--o{ account_leases : "owns slots (1 active per slot)"
    cli_accounts ||--o{ account_quota_windows : "tracks 5h/7d windows"
    cli_accounts ||--o{ attempt_usage_log : "logs immutable usage"
    cli_accounts ||--o{ auth_sessions : "serializes OAuth"
    auth_sessions ||--o{ ws_tickets : "issues 1-time WS ticket"
    agent_presets ||--o{ execution_jobs : "templates"
    execution_jobs ||--o{ execution_attempts : "tracks physical calls"
    execution_jobs ||--o{ webhook_outbox : "emits status events"
    webhook_endpoints ||--o{ webhook_outbox : "targets HTTPS URL"
```

---

## 2. Конечные автоматы состояний (Mermaid)

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : acquire_account_lease() [generation++]
    ACTIVE --> ACTIVE : heartbeat_lease() [owner, gen, expires_at > now()]
    ACTIVE --> RELEASED : finalize_attempt_and_publish() [full fencing TX]
    ACTIVE --> RECLAIMING : TTL expired / startup reconciliation
    RECLAIMING --> RECLAIMED : cgroup.kill confirmed empty cgroup.procs
    RELEASED --> [*]
    RECLAIMED --> [*]
```

```mermaid
stateDiagram-v2
    [*] --> QUEUED : POST /v1/documents/analyze (202/sync/sse)
    QUEUED --> INGESTING : ingest-worker spawned
    INGESTING --> RUNNING : snapshot published (RO)
    INGESTING --> FAILED : ZIP-bomb / XXE / OOM / parse error
    RUNNING --> VALIDATING : CLI / HTTP response received
    VALIDATING --> REPAIRING : model error & turn < max_repair_turns
    REPAIRING --> VALIDATING : repair turn response (same route!)
    VALIDATING --> COMPLETED : valid (including source_discrepancy=true)
    VALIDATING --> VALIDATION_FAILED : repair budget exhausted
    RUNNING --> UNKNOWN_OUTCOME : EOF/disconnect after dispatch
    RUNNING --> CANCELLED : cancel_requested / SIGTERM
    QUEUED --> CANCELLED : cancel_requested
    RUNNING --> FAILED : unrecoverable / deadline exceeded
```

---

## 3. Точные интерфейсы и SQL-запросы репозиториев `agenthub-db`

### 3.1. `LeaseRepo` (`crates/agenthub-db/src/lease.rs`)

```rust
pub struct AcquireLeaseParams {
    pub account_id: AccountId,
    pub slot: i32,                  // 0 для записываемых CLI-профилей в v1
    pub job_id: JobId,
    pub attempt_id: AttemptId,
    pub attempt_number: i32,
    pub is_repair: bool,
    pub route_name: String,
    pub resolved_model: String,
    pub owner_instance: String,     // "{node_id}:{process_uuid}"
    pub node_id: String,
    pub cgroup_path: String,
    pub ttl_secs: i64,              // по умолчанию 30
}

pub struct AcquiredLease {
    pub lease_id: LeaseId,
    pub account_id: AccountId,
    pub slot: i32,
    pub attempt_id: AttemptId,
    pub owner_instance: String,
    pub generation: i64,
    pub expires_at: DateTime<Utc>,
}

pub enum FinalizeOutcome {
    Published { job_transitioned_to_terminal: bool },
    /// Идемпотентный повтор уже зафиксированной финализации той же winning attempt!
    AlreadyPublished,
    LeaseLost,
}
```

#### SQL 1 — `claim_job_for_ingest`, `acquire_job_and_account_lease` и `claim_job_for_http_fallback`
Все переходы владения job используют явную строчную блокировку (`SELECT ... FOR UPDATE`) с проверкой ожидаемого `job_generation` и `owner_instance` (и `SET LOCAL lock_timeout = '2s'`):

1. **Захват `QUEUED` задачи на ingest (`claim_job_for_ingest`):**
   ```sql
   SET LOCAL lock_timeout = '2s';
   SELECT id, job_generation, status, cancel_requested_at, deadline_at
   FROM execution_jobs
   WHERE id = $1 AND node_id = $2
   FOR UPDATE SKIP LOCKED;
   -- Проверяем в Rust: status == 'QUEUED' && cancel_requested_at.is_none() && clock_timestamp < deadline_at.
   UPDATE execution_jobs
   SET status = 'INGESTING', owner_instance = $3, job_generation = job_generation + 1
   WHERE id = $1 AND job_generation = $4
   RETURNING job_generation;
   ```
   *(При рестарте после падения в `INGESTING` startup reconciliation проверяет отсутствие живой cgroup `ingest-<job_id>` и переводит `INGESTING` обратно в `QUEUED` до истечения `deadline_at`, либо в `FAILED`.)*

2. **Захват CLI-аккаунта (`acquire_job_and_account_lease`) в фиксированном порядке `execution_jobs` → `cli_accounts`:**
   - **Никогда не принимает произвольную `RUNNING` задачу!** Требуется точное совпадение:
     - либо `status IN ('QUEUED', 'INGESTING')` с ожидаемым `(owner_instance, expected_job_generation)` от текущего диспетчера,
     - либо `status = 'RUNNING'` **ТОЛЬКО** для разрешённого failover того же `owner_instance` и точного `expected_job_generation` (второй диспетчер НЕ может перехватить уже занятую задачу!).
   ```sql
   SET LOCAL lock_timeout = '2s';

   -- 1. Блокируем саму задачу без ожидания (SKIP LOCKED) и проверяем владельца/поколение/отмену
   SELECT id, tenant_id, status, node_id, owner_instance, job_generation, cancel_requested_at, deadline_at
   FROM execution_jobs
   WHERE id = $1
   FOR UPDATE SKIP LOCKED;
   -- В Rust проверяем: owner_instance == expected_owner && job_generation == expected_job_gen
   -- && cancel_requested_at.is_none() (а дедлайн дополнительно отсекается по clock_timestamp() в UPDATE ниже!).

   -- 2. Блокируем аккаунт в фиксированном порядке (job -> account)
   SELECT id, lease_generation, status, node_id, cooldown_until,
          owner_tenant_id, allowed_tenants, allow_shared_tenants, allow_auto_failover_on_429
   FROM cli_accounts
   WHERE id = $2
   FOR UPDATE SKIP LOCKED;
   -- Повторно проверяем EligibilityMatrix, status = 'ACTIVE', node_id = $node_id,
   -- отсутствие cooldown в account_quota_windows для нужной model_group!

   -- 3. Инкрементируем поколения job (с проверкой clock_timestamp() < deadline_at под lock!) и аккаунта
   UPDATE execution_jobs
   SET status = 'RUNNING',
       owner_instance = $3,
       job_generation = job_generation + 1,
       pinned_account_id = $2
   WHERE id = $1 AND job_generation = $4 AND clock_timestamp() < deadline_at
   RETURNING job_generation;
   -- Если 0 строк -> ROLLBACK и вернуть DeadlineExceeded/LeaseLost!

   UPDATE cli_accounts
   SET lease_generation = lease_generation + 1,
       last_dispatched_at = clock_timestamp(),
       updated_at = clock_timestamp()
   WHERE id = $2
   RETURNING lease_generation;

   -- 4. Создаём единую аренду профиля (lease_purpose = 'work', slot = 0).
   INSERT INTO account_leases (id, account_id, slot, lease_purpose, job_id, owner_instance, node_id, cgroup_path, generation, state, expires_at)
   VALUES ($1, $2, 0, 'work', $3, $4, $5, $6, $7, 'ACTIVE', clock_timestamp() + make_interval(secs => $8))
   RETURNING expires_at;

   -- 5. Создаём первую запись execution_attempts (с композитным FK lease_id, job_id, account_id)
   INSERT INTO execution_attempts (id, job_id, lease_id, attempt_number, call_index, is_repair, route_tier, route_name, account_id, lease_generation, resolved_model, status)
   VALUES ($1, $2, $3, $4, 0, false, 'cli', $5, $6, $7, $8, 'RUNNING');
   ```

3. **Маркировка `dispatched_at` (только при подтверждённом активном владении — 2 оператора, чтобы `clock_timestamp()` вычислялся СТРОГО ПОСЛЕ захвата `FOR UPDATE`!):**
   - Для CLI:
     ```sql
     SET LOCAL lock_timeout = '2s';
     -- Шаг 1: Захватываем строчную блокировку (без clock_timestamp() в SELECT — в PostgreSQL LockRows может блокироваться после вычисления targetlist!)
     SELECT id FROM account_leases
     WHERE id = $1 AND owner_instance = $2 AND generation = $3 AND state = 'ACTIVE'
     FOR UPDATE;
     -- Если 0 строк -> ROLLBACK и возврат DomainError::LeaseLost

     -- Шаг 2: clock_timestamp() вычисляется уже ПОД удерживаемой блокировкой!
     UPDATE execution_attempts a
     SET dispatched_at = clock_timestamp()
     FROM account_leases l
     WHERE a.id = $4 AND a.lease_id = l.id AND a.dispatched_at IS NULL
       AND l.id = $1 AND l.owner_instance = $2 AND l.generation = $3
       AND l.state = 'ACTIVE' AND clock_timestamp() < l.expires_at
     RETURNING a.id;
     -- Если 0 строк -> ROLLBACK и возврат DomainError::LeaseLost
     ```
   - Для HTTP fallback: аналогично захват `claim_job_for_http_fallback` проверяет `(id, owner_instance, expected_job_generation)`, вставляет `execution_attempts (route_tier='http_fallback', lease_id=NULL, account_id=NULL)` и фиксирует `dispatched_at` до HTTP-запроса. При рестарте in-flight HTTP-попытка с `dispatched_at IS NOT NULL` переводится в `UNKNOWN_OUTCOME`, с `dispatched_at IS NULL` — в `FAILED_ORPHANED`.

#### SQL 2 — `heartbeat_lease` (2 оператора в одной транзакции: сначала `FOR UPDATE`, затем `UPDATE ... WHERE clock_timestamp() < expires_at`!)
```sql
SET LOCAL lock_timeout = '2s';

-- Шаг 1: Сначала получаем строчную блокировку (НЕ вычисляем clock_timestamp() до LockRows!).
SELECT id
FROM account_leases
WHERE id = $1 AND owner_instance = $2 AND generation = $3 AND state = 'ACTIVE'
FOR UPDATE;
-- Если 0 строк -> ROLLBACK и возврат false (аренда утрачена)!

-- Шаг 2: Строка уже заблокирована нами; теперь проверяем clock_timestamp() < expires_at в самом UPDATE!
UPDATE account_leases
SET heartbeat_at = clock_timestamp(),
    expires_at   = clock_timestamp() + make_interval(secs => $4)
WHERE id = $1
  AND owner_instance = $2
  AND generation = $3
  AND state = 'ACTIVE'
  AND clock_timestamp() < expires_at
RETURNING expires_at;
-- Если 0 строк -> ROLLBACK и возврат false (TTL истёк за время ожидания lock)!
```

#### SQL 3 — `finalize_attempt_and_publish` (lock job FIRST + проверка состояния ДО любых записей + 2-шаговый `clock_timestamp()` fencing!)
```sql
SET LOCAL lock_timeout = '2s';

-- Шаг 0: Блокируем execution_jobs ПЕРВЫМ и сразу проверяем допустимость перехода ДО любых изменений!
SELECT winning_attempt_id, status, owner_instance, job_generation
FROM execution_jobs
WHERE id = $job_id
FOR UPDATE;
-- Ветвление в Rust до Шага 1:
--   a) 0 строк -> ROLLBACK, вернуть Err(DomainError::NotFound).
--   b) winning_attempt_id == Some($attempt_id) -> COMMIT, вернуть Ok(FinalizeOutcome::AlreadyPublished) (идемпотентный повтор).
--   c) owner_instance != Some($owner_instance)
--      OR job_generation != $expected_job_generation
--      OR status IN ('COMPLETED', 'FAILED', 'VALIDATION_FAILED', 'CANCELLED', 'UNKNOWN_OUTCOME')
--      -> НЕМЕДЛЕННЫЙ ROLLBACK (ни lease, ни attempt, ни usage_log не тронуты!), вернуть Ok(FinalizeOutcome::LeaseLost).

-- Шаг 1: Сначала захватываем lock на account_leases, затем вторым оператором проверяем clock_timestamp() < expires_at!
SELECT id
FROM account_leases
WHERE id = $1 AND owner_instance = $2 AND generation = $3 AND state = 'ACTIVE'
FOR UPDATE;
-- Если 0 строк -> ROLLBACK и вернуть Ok(FinalizeOutcome::LeaseLost)!

UPDATE account_leases
SET state = 'RELEASED',
    released_at = clock_timestamp()
WHERE id = $1
  AND owner_instance = $2
  AND generation = $3
  AND state = 'ACTIVE'
  AND clock_timestamp() < expires_at
RETURNING id;
-- Если 0 строк -> ROLLBACK (ничего не записано!) и вернуть Ok(FinalizeOutcome::LeaseLost)!

-- Шаг 2: Фиксируем execution_attempts (с обязательным RETURNING id — если попытка не принадлежит этой активной аренде или уже закрыта -> ROLLBACK!)
UPDATE execution_attempts
SET status = $2, input_tokens = $3, cached_read_tokens = $4, output_tokens = $5,
    reasoning_tokens = $6, cost_usd = $7, duration_ms = $8, result_artifact_path = $9,
    error_code = $10, finished_at = clock_timestamp()
WHERE id = $1 AND job_id = $job_id AND lease_id = $lease_id AND status = 'RUNNING'
RETURNING id;
-- Если 0 строк -> НЕМЕДЛЕННЫЙ ROLLBACK (не освобождать аренду и не публиковать чужую/старую попытку!) и вернуть Ok(FinalizeOutcome::LeaseLost)!

-- Шаг 3: Единый протокол `record_attempt_usage` в этой же транзакции!
-- 3a) Гарантируем строки account_quota_windows (window_state = 'UNKNOWN' по CHECK из 0001_init_accounts_and_leases.sql!)
--     и блокируем их в порядке возрастания window_seconds (18000 -> 604800) СТРОГО ДО вставки в attempt_usage_log
--     (иерархия блокировок: execution_jobs -> account_leases -> account_quota_windows(18000 -> 604800), без дедлока с apply_probe_snapshot!).
INSERT INTO account_quota_windows (account_id, model_group, window_seconds, quota_scope_id, window_state, window_generation, provider_reported_used, estimated_delta, is_allowed, updated_at)
VALUES ($account_id, $model_group, 18000, $quota_scope_id, 'UNKNOWN', $win_gen_5h, 0.0, 0.0, true, clock_timestamp()),
       ($account_id, $model_group, 604800, $quota_scope_id, 'UNKNOWN', $win_gen_7d, 0.0, 0.0, true, clock_timestamp())
ON CONFLICT (account_id, model_group, window_seconds) DO NOTHING;

SELECT window_seconds
FROM account_quota_windows
WHERE account_id = $account_id AND model_group = $model_group AND window_seconds IN (18000, 604800)
ORDER BY window_seconds ASC
FOR UPDATE;

-- 3b) Пишем неизменяемую запись в attempt_usage_log с ЯВНЫМ created_at = clock_timestamp()
--     (НЕ now() — чтобы время записи гарантированно было ПОСЛЕ захвата обоих FOR UPDATE и не пропускалось фильтром created_at > probed_at!)
--     и увеличиваем estimated_delta РОВНО при первой вставке (RETURNING id)!
INSERT INTO attempt_usage_log (account_id, route_name, model_group, window_generation, job_id, attempt_id, call_index, input_tokens, cached_read_tokens, output_tokens, reasoning_tokens, estimated_5h_delta, estimated_7d_delta, cost_usd, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, clock_timestamp())
ON CONFLICT (attempt_id, call_index) DO NOTHING
RETURNING id;

-- Если 3b вернул строку -> инкрементируем estimated_delta на уже заблокированных окнах:
UPDATE account_quota_windows
SET estimated_delta = estimated_delta + CASE WHEN window_seconds = 18000 THEN $12 ELSE $13 END,
    updated_at      = clock_timestamp()
WHERE account_id = $account_id AND model_group = $model_group AND window_seconds IN (18000, 604800);

-- Шаг 4: Переход execution_jobs в терминальный статус (защита UNKNOWN_OUTCOME!)
UPDATE execution_jobs
SET status = $2, resolved_route = $3, resolved_model = $4, result_artifact_path = $5,
    winning_attempt_id = $6, error_code = $7, error_message = $8,
    total_input_tokens = total_input_tokens + $9, total_cached_tokens = total_cached_tokens + $10,
    total_output_tokens = total_output_tokens + $11, total_cost_usd = total_cost_usd + $12,
    finished_at = clock_timestamp()
WHERE id = $1 AND owner_instance = $13 AND job_generation = $14
  AND status NOT IN ('COMPLETED', 'FAILED', 'VALIDATION_FAILED', 'CANCELLED', 'UNKNOWN_OUTCOME')
RETURNING id;
-- Защитная проверка: если 0 строк -> ROLLBACK всей транзакции (включая lease/attempt/usage_log/quotas!) и вернуть Ok(FinalizeOutcome::LeaseLost)!

-- Шаг 5: Если Шаг 4 вернул строку -> отдельный gen_random_uuid() НА КАЖДУЮ СТРОКУ webhook_endpoints!
WITH events AS (
    SELECT gen_random_uuid() AS eid, e.id AS endpoint_id
    FROM webhook_endpoints e
    WHERE e.tenant_id = $1 AND e.enabled = true
)
INSERT INTO webhook_outbox (event_id, endpoint_id, tenant_id, job_id, event_type, payload)
SELECT eid, endpoint_id, $1, $2, $3,
       jsonb_build_object('event_id', eid, 'job_id', $2, 'status', $4)
FROM events;
```

#### SQL 3b — Раздельные финализаторы без CLI lease
1. **`finalize_http_attempt_and_publish`:** в одной транзакции сначала блокирует `execution_jobs` (`SELECT winning_attempt_id, status, owner_instance, job_generation ... FOR UPDATE`): при `winning_attempt_id == Some($attempt_id)` → `COMMIT` и `AlreadyPublished`; если `(owner_instance, job_generation)` не совпадает ИЛИ `status IN ('COMPLETED', 'FAILED', 'VALIDATION_FAILED', 'CANCELLED', 'UNKNOWN_OUTCOME')` → немедленный `ROLLBACK` и `LeaseLost` ДО любых изменений `execution_attempts`/`attempt_usage_log`! Затем обновляет `execution_attempts` (`WHERE id = $1 AND job_id = $job_id AND lease_id IS NULL AND route_tier = 'http_fallback' AND status = 'RUNNING' RETURNING id`; если 0 строк → немедленный `ROLLBACK` и `LeaseLost`!), вставляет `attempt_usage_log` (`account_id=NULL`, `route_name`), обновляет `execution_jobs` (`RETURNING id`, при 0 строк → `ROLLBACK`) и вставляет события `webhook_outbox` через `WITH events`.
2. **`finalize_job_terminal_no_attempt` (для ошибки ingest или отмены `QUEUED` job):** в одной транзакции блокирует `execution_jobs` (`FOR UPDATE`), **обязательно проверяет допустимое нетерминальное состояние**:
   - ветка отмены из очереди: `status = 'QUEUED'` (обновление с `WHERE id = $1 AND status = 'QUEUED' RETURNING id`);
   - ветка ошибки ingest: `status = 'INGESTING' AND owner_instance = $2 AND job_generation = $3` (обновление с `WHERE id = $1 AND owner_instance = $2 AND job_generation = $3 AND status = 'INGESTING' RETURNING id`).
   Если `UPDATE` вернул 0 строк (job уже в терминальном статусе или перешла другому владельцу) → `ROLLBACK` и возврат `FinalizeOutcome::JobAlreadyTerminal` / `LeaseLost` (outbox не пишется). Никаких фиктивных HTTP-попыток или `attempt_usage_log` не создаётся!

#### SQL 4 — `mark_expired_leases_reclaiming` & `complete_lease_reclaim` (единый recovery для `work`/`login`/`refresh`/`probe`!)
```sql
UPDATE account_leases
SET state = 'RECLAIMING'
WHERE node_id = $1
  AND state = 'ACTIVE'
  AND clock_timestamp() >= expires_at
RETURNING id, account_id, lease_purpose, job_id, auth_session_id, cgroup_path, process_pgid, process_start_ticks, generation;
```
После подтверждённой остановки дерева процессов (в `strict_v2` — пустой `cgroup.procs`; в `fallback_pgroup` — проверка отсутствия живых процессов с тем же `pgid` и `process_start_ticks` в `/proc/<pid>/stat` или сменившийся контейнерный `boot_id`): переводим `account_leases.state = 'RECLAIMED'`, а попытку классифицируем по `dispatched_at` (`NULL` → `FAILED_ORPHANED`, `NOT NULL` → `UNKNOWN_OUTCOME`).

---

### 3.2. `QuotaRepo` (`crates/agenthub-db/src/quotas.rs`)

#### `apply_probe_snapshot` (захват строчной блокировки `account_quota_windows` СТРОГО ДО чтения `attempt_usage_log` + `quota_scope_id` + строгое `>`!)
```sql
SET LOCAL lock_timeout = '2s';

-- Шаг 1: Гарантируем существование строки и захватываем FOR UPDATE ДО чтения attempt_usage_log!
-- Это полностью исключает потерю дельты от параллельного record_attempt_usage,
-- который также сначала блокирует account_quota_windows (в порядке возрастания window_seconds: 18000 -> 604800),
-- а уже затем вставляет строку в attempt_usage_log и инкрементирует estimated_delta.
INSERT INTO account_quota_windows (
    account_id, model_group, window_seconds, quota_scope_id, window_state,
    window_generation, provider_reported_used, estimated_delta,
    resets_at, last_probed_at, is_allowed, updated_at
)
VALUES ($1, $2, $3, $4, $5, 1, $6, 0.0, $8, NULL, $9, clock_timestamp())
ON CONFLICT (account_id, model_group, window_seconds) DO NOTHING;

SELECT last_probed_at
FROM account_quota_windows
WHERE account_id = $1 AND model_group = $2 AND window_seconds = $3
FOR UPDATE;
-- Если last_probed_at IS NOT NULL AND $7 <= last_probed_at -> COMMIT и выход без перезаписи (запоздалая/равная проба)!

-- Шаг 2: Под уже удерживаемым FOR UPDATE считаем fresh_delta и обновляем окно!
-- В режиме READ COMMITTED этот SELECT видит все зафиксированные до захвата lock записи attempt_usage_log,
-- а новые параллельные record_attempt_usage ждут нашу блокировку на account_quota_windows.
WITH fresh_delta AS (
    SELECT
        COALESCE(SUM(CASE WHEN $3 = 18000 THEN estimated_5h_delta ELSE estimated_7d_delta END), 0.0) AS delta
    FROM attempt_usage_log
    WHERE account_id = $1
      AND model_group = $2
      AND created_at > $7
)
UPDATE account_quota_windows q
SET quota_scope_id         = $4,
    window_state           = $5,
    window_generation      = CASE
                               WHEN $8 IS NOT NULL
                                AND (q.resets_at IS NULL OR $8 > q.resets_at)
                               THEN q.window_generation + 1
                               ELSE q.window_generation
                             END,
    provider_reported_used = $6,
    estimated_delta        = fd.delta,
    resets_at              = $8,
    last_probed_at         = $7,
    is_allowed             = $9,
    updated_at             = clock_timestamp()
FROM fresh_delta fd
WHERE q.account_id = $1
  AND q.model_group = $2
  AND q.window_seconds = $3
  AND (q.last_probed_at IS NULL OR $7 > q.last_probed_at);
```

#### `apply_quota_cooldown` (карантин строго по подтверждённой области квоты `quota_scope_id` в `account_quota_windows`!)
```sql
UPDATE account_quota_windows
SET cooldown_until  = GREATEST(COALESCE(cooldown_until, '-infinity'::timestamptz), $2),
    cooldown_reason = $3,
    updated_at      = clock_timestamp()
WHERE quota_scope_id = $1;
```
*Примечание о порядке блокировок квот:* и `record_attempt_usage`, и `apply_probe_snapshot` **сначала** блокируют строки `account_quota_windows` по `(account_id, model_group, window_seconds)` в возрастающем порядке `window_seconds` (`18000` → `604800`), и только под этим lock читают/пишут `attempt_usage_log` и обновляют `estimated_delta`, используя серверное время `clock_timestamp()` и строгое неравенство `$7 > q.last_probed_at`.

---

### 3.3. `JobRepo`, `WsTicketRepo`, `OutboxRepo`
- **`create_job_idempotent`:** внутри одной транзакции сначала берёт `SELECT pg_advisory_xact_lock(hashtext($tenant_id::text))`:
  1. **Первым шагом** (ДО проверки лимита `max_concurrent_jobs`!) при `idempotency_key IS NOT NULL` ищет `SELECT id, request_sha256, status FROM execution_jobs WHERE tenant_id = $1 AND idempotency_key = $2`: если запись найдена и `existing.request_sha256 != params.request_sha256` → `DomainError::IdempotencyConflict`, иначе немедленно возвращает существующий `id` (даже если у `tenant_id` сейчас занято ровно `max_concurrent_jobs` слотов!).
  2. **Вторым шагом** (только для новой задачи) проверяет `COUNT(*) < max_concurrent_jobs` по всем активным статусам (`'QUEUED'`, `'INGESTING'`, `'RUNNING'`, `'VALIDATING'`, `'REPAIRING'` — точное совпадение с частичным индексом `idx_execution_jobs_tenant_active`!) и выполняет `INSERT INTO execution_jobs (...) RETURNING id`.
- **`redeem_ticket_once` (`ws_tickets.rs`):**
  ```sql
  UPDATE ws_tickets
  SET redeemed_at = now()
  WHERE token_hash = $1
    AND admin_user = $2
    AND auth_session_id = $3
    AND redeemed_at IS NULL
    AND expires_at > now()
  RETURNING id;
  ```
- **`claim_pending_batch` (`outbox.rs`, короткая транзакция без удержания блокировок на сетевом вызове):**
  ```sql
  WITH batch AS (
      SELECT o.event_id
      FROM webhook_outbox o
      JOIN webhook_endpoints e ON e.id = o.endpoint_id
      WHERE (
          (o.status = 'PENDING' AND o.next_attempt_at <= clock_timestamp())
          OR (o.status = 'DELIVERING' AND o.claim_expires_at <= clock_timestamp())
      )
      ORDER BY o.next_attempt_at ASC
      LIMIT $1
      FOR UPDATE OF o SKIP LOCKED
  )
  UPDATE webhook_outbox o
  SET status = 'DELIVERING',
      claimed_by = $2,
      claim_expires_at = clock_timestamp() + make_interval(secs => $3)
  FROM batch
  WHERE o.event_id = batch.event_id
  RETURNING o.event_id, o.endpoint_id, o.tenant_id, o.job_id, o.event_type, o.payload, o.attempts;
  ```
- **Ретеншн (`retention.rs`):** регулярное удаление истёкших записей согласно `RetentionConfig` (`uploads_ttl_hours = 24`, `results_ttl_hours = 24`, `auth_sessions_ttl_hours = 24`, `webhook_delivered_ttl_days = 7`, `webhook_dead_letter_ttl_days = 30`, `job_metadata_ttl_days = 90`).
