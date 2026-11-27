-- 0002_presets_jobs_clients_outbox.sql
-- Клиенты API, версионированные неизменяемые пресеты (slug, version), файлы (/v1/files),
-- долговечные execution_jobs с job_generation, execution_attempts с dispatched_at,
-- attempt_usage_log (CLI + HTTP), webhooks outbox (с DELIVERING claim) и ws_tickets.

-- 5. Клиентские API-ключи (key_id + secret_hmac)
CREATE TABLE api_clients (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id               UUID NOT NULL,
    key_id                  TEXT NOT NULL UNIQUE,
    secret_hmac             TEXT NOT NULL,
    label                   TEXT NOT NULL,
    scopes                  JSONB NOT NULL DEFAULT '["chat:write","documents:analyze","jobs:read"]'::jsonb,
    max_concurrent_jobs     INT NOT NULL DEFAULT 4 CHECK (max_concurrent_jobs >= 1),
    max_cost_usd_per_job    NUMERIC(10, 4) NOT NULL DEFAULT 2.0000 CHECK (max_cost_usd_per_job >= 0),
    allow_external_egress   BOOLEAN NOT NULL DEFAULT false,
    revoked_at              TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_api_clients_tenant ON api_clients (tenant_id);

-- 6. Версионированные неизменяемые пресеты: PK (slug, version)!
-- Обновление пресета вставляет новую версию, никогда не перезаписывая версию, на которую ссылается queued job!
CREATE TABLE agent_presets (
    slug                    TEXT NOT NULL,
    version                 INT NOT NULL CHECK (version >= 1),
    is_latest               BOOLEAN NOT NULL DEFAULT true,
    title                   TEXT NOT NULL,
    system_prompt           TEXT NOT NULL,
    preferred_models        JSONB NOT NULL DEFAULT '{}'::jsonb,
    reasoning_effort        TEXT NOT NULL DEFAULT 'high'
                            CHECK (reasoning_effort IN ('low', 'medium', 'high', 'xhigh', 'max')),
    max_reasoning_effort    TEXT NOT NULL DEFAULT 'xhigh'
                            CHECK (max_reasoning_effort IN ('low', 'medium', 'high', 'xhigh', 'max')),
    sandbox_policy          TEXT NOT NULL DEFAULT 'doc_read'
                            CHECK (sandbox_policy IN ('doc_read', 'workspace_compute')),
    allowed_tools           JSONB NOT NULL DEFAULT '["view_file","grep_search"]'::jsonb,
    skills_enabled          JSONB NOT NULL DEFAULT '[]'::jsonb,
    mcp_servers             JSONB NOT NULL DEFAULT '{}'::jsonb,
    default_json_schema     JSONB,
    enable_smeta_validator  BOOLEAN NOT NULL DEFAULT false,
    max_repair_turns        INT NOT NULL DEFAULT 1 CHECK (max_repair_turns BETWEEN 0 AND 2),
    methodology_config      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (slug, version)
);

CREATE UNIQUE INDEX uq_agent_presets_latest
    ON agent_presets (slug)
    WHERE is_latest = true;

-- 7. Долговечный реестр загруженных файлов для /v1/files
CREATE TABLE uploaded_files (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID NOT NULL,
    node_id             TEXT NOT NULL,
    purpose             TEXT NOT NULL CHECK (purpose IN ('user_data', 'assistants')),
    original_filename   TEXT NOT NULL,
    detected_format     TEXT NOT NULL,
    storage_path        TEXT NOT NULL UNIQUE,
    size_bytes          BIGINT NOT NULL CHECK (size_bytes >= 0),
    sha256              TEXT NOT NULL,
    expires_at          TIMESTAMPTZ NOT NULL,
    deleted_at          TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_uploaded_files_tenant ON uploaded_files (tenant_id, created_at DESC);
CREATE INDEX idx_uploaded_files_expiry ON uploaded_files (expires_at) WHERE deleted_at IS NULL;

-- 8. Долговечный реестр задач (jobs) с job-level fencing (owner_instance, job_generation)
-- и долговечным request_manifest_path для воспроизводимого исполнения после 202 Accepted!
CREATE TABLE execution_jobs (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id               UUID NOT NULL,
    node_id                 TEXT NOT NULL,
    caller_project          TEXT NOT NULL,
    idempotency_key         TEXT,
    request_sha256          TEXT NOT NULL,
    execution_mode          TEXT NOT NULL CHECK (execution_mode IN ('sync', 'sse', 'async')),
    preset_slug             TEXT,
    preset_version          INT,
    status                  TEXT NOT NULL DEFAULT 'QUEUED'
                            CHECK (status IN ('QUEUED', 'INGESTING', 'RUNNING', 'VALIDATING', 'REPAIRING', 'COMPLETED', 'FAILED', 'VALIDATION_FAILED', 'CANCELLED', 'UNKNOWN_OUTCOME')),

    -- Fencing на уровне job (защищает от двойного захвата одной QUEUED job и даёт финализацию без CLI lease!)
    owner_instance          TEXT,
    job_generation          BIGINT NOT NULL DEFAULT 0,

    pinned_account_id       UUID REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    resolved_route          TEXT,
    resolved_model          TEXT,
    request_manifest_path   TEXT NOT NULL,
    upload_dir              TEXT,
    snapshot_dir            TEXT,
    snapshot_sha256         TEXT,
    result_artifact_path    TEXT,
    winning_attempt_id      UUID,
    error_code              TEXT,
    error_message           TEXT,
    total_input_tokens      BIGINT NOT NULL DEFAULT 0 CHECK (total_input_tokens >= 0),
    total_cached_tokens     BIGINT NOT NULL DEFAULT 0 CHECK (total_cached_tokens >= 0),
    total_output_tokens     BIGINT NOT NULL DEFAULT 0 CHECK (total_output_tokens >= 0),
    total_cost_usd          NUMERIC(12, 6) NOT NULL DEFAULT 0 CHECK (total_cost_usd >= 0),
    deadline_at             TIMESTAMPTZ NOT NULL,
    cancel_requested_at     TIMESTAMPTZ,
    artifact_purged_at      TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at             TIMESTAMPTZ,

    FOREIGN KEY (preset_slug, preset_version) REFERENCES agent_presets(slug, version) ON DELETE RESTRICT,
    UNIQUE (id, tenant_id)
);

CREATE UNIQUE INDEX uq_execution_jobs_idempotency
    ON execution_jobs (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_execution_jobs_queue
    ON execution_jobs (node_id, status, created_at);
CREATE INDEX idx_execution_jobs_tenant_active
    ON execution_jobs (tenant_id, status)
    WHERE status IN ('QUEUED', 'INGESTING', 'RUNNING', 'VALIDATING', 'REPAIRING');

-- Привязка account_leases.job_id -> execution_jobs(id)
ALTER TABLE account_leases
    ADD CONSTRAINT fk_account_leases_job FOREIGN KEY (job_id) REFERENCES execution_jobs(id) ON DELETE RESTRICT;
ALTER TABLE account_leases
    ADD CONSTRAINT fk_account_leases_auth_session FOREIGN KEY (auth_session_id) REFERENCES auth_sessions(id) ON DELETE RESTRICT;

-- 9. Физические вызовы модели (исходный и каждый repair-ход — отдельные строки, привязанные к одному lease_id!)
CREATE TABLE execution_attempts (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id                  UUID NOT NULL REFERENCES execution_jobs(id) ON DELETE RESTRICT,
    lease_id                UUID,
    attempt_number          INT NOT NULL CHECK (attempt_number >= 1),
    call_index              INT NOT NULL DEFAULT 0 CHECK (call_index >= 0),
    is_repair               BOOLEAN NOT NULL DEFAULT false,
    route_tier              TEXT NOT NULL CHECK (route_tier IN ('cli', 'http_fallback')),
    route_name              TEXT NOT NULL,
    account_id              UUID REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    lease_generation        BIGINT,
    resolved_model          TEXT,
    status                  TEXT NOT NULL DEFAULT 'RUNNING'
                            CHECK (status IN ('RUNNING', 'SUCCEEDED', 'RATE_LIMITED', 'AUTH_EXPIRED', 'VALIDATION_FAILED', 'TIMEOUT', 'CANCELLED', 'LEASE_LOST', 'UNKNOWN_OUTCOME', 'FAILED_ORPHANED', 'FAILED')),
    -- Долговечный маркер: NULL => упал ДО отправки провайдеру (FAILED_ORPHANED); NOT NULL => UNKNOWN_OUTCOME!
    dispatched_at           TIMESTAMPTZ,
    input_tokens            BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    cached_read_tokens      BIGINT NOT NULL DEFAULT 0 CHECK (cached_read_tokens >= 0),
    output_tokens           BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    reasoning_tokens        BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
    cost_usd                NUMERIC(12, 6) NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
    duration_ms             INT CHECK (duration_ms IS NULL OR duration_ms >= 0),
    result_artifact_path    TEXT,
    error_code              TEXT,
    started_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at             TIMESTAMPTZ,
    UNIQUE (job_id, attempt_number),
    UNIQUE (id, job_id),
    -- Композитный FK гарантирует, что lease_id принадлежит ТОЙ ЖЕ job и ТОМУ ЖЕ account_id!
    FOREIGN KEY (lease_id, job_id, account_id) REFERENCES account_leases(id, job_id, account_id) ON DELETE RESTRICT,
    CHECK (
        (route_tier = 'cli' AND lease_id IS NOT NULL AND account_id IS NOT NULL)
        OR (route_tier = 'http_fallback' AND lease_id IS NULL)
    )
);

-- Гарантия, что winning_attempt_id принадлежит той же самой job!
ALTER TABLE execution_jobs
    ADD CONSTRAINT fk_execution_jobs_winner
    FOREIGN KEY (winning_attempt_id, id) REFERENCES execution_attempts(id, job_id);

-- 10. Неизменяемый журнал фактического расхода (CLI и HTTP-резерв; композитный FK гарантирует принадлежность attempt одной job!)
CREATE TABLE attempt_usage_log (
    id                      BIGSERIAL PRIMARY KEY,
    account_id              UUID REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    route_name              TEXT NOT NULL,
    model_group             TEXT NOT NULL,
    window_generation       BIGINT,
    job_id                  UUID NOT NULL,
    attempt_id              UUID NOT NULL,
    call_index              INT NOT NULL DEFAULT 0 CHECK (call_index >= 0),
    input_tokens            BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    cached_read_tokens      BIGINT NOT NULL DEFAULT 0 CHECK (cached_read_tokens >= 0),
    output_tokens           BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    reasoning_tokens        BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
    estimated_5h_delta      DOUBLE PRECISION NOT NULL DEFAULT 0.0 CHECK (estimated_5h_delta >= 0.0),
    estimated_7d_delta      DOUBLE PRECISION NOT NULL DEFAULT 0.0 CHECK (estimated_7d_delta >= 0.0),
    cost_usd                NUMERIC(12, 6) NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (attempt_id, call_index),
    FOREIGN KEY (attempt_id, job_id) REFERENCES execution_attempts(id, job_id) ON DELETE RESTRICT
);

CREATE INDEX idx_attempt_usage_log_reconcile
    ON attempt_usage_log (account_id, model_group, created_at)
    WHERE account_id IS NOT NULL;

-- 11. Зарегистрированные HTTPS webhook-эндпоинты на tenant (секрет генерируется сервером!)
CREATE TABLE webhook_endpoints (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID NOT NULL,
    url                 TEXT NOT NULL CHECK (url LIKE 'https://%'),
    signing_secret_ref  TEXT NOT NULL,
    enabled             BOOLEAN NOT NULL DEFAULT true,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (id, tenant_id)
);

CREATE INDEX idx_webhook_endpoints_tenant
    ON webhook_endpoints (tenant_id)
    WHERE enabled = true;

-- 12. Транзакционный outbox доставки webhooks (с DELIVERING claim и гарантией общего tenant_id!)
CREATE TABLE webhook_outbox (
    event_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    endpoint_id         UUID NOT NULL,
    tenant_id           UUID NOT NULL,
    job_id              UUID NOT NULL,
    event_type          TEXT NOT NULL,
    payload             JSONB NOT NULL,
    status              TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING', 'DELIVERING', 'DELIVERED', 'DEAD_LETTER', 'CANCELLED')),
    attempts            INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    claimed_by          TEXT,
    claim_expires_at    TIMESTAMPTZ,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_http_status    INT,
    last_error          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at        TIMESTAMPTZ,

    FOREIGN KEY (endpoint_id, tenant_id) REFERENCES webhook_endpoints(id, tenant_id) ON DELETE CASCADE,
    FOREIGN KEY (job_id, tenant_id) REFERENCES execution_jobs(id, tenant_id) ON DELETE CASCADE
);

CREATE INDEX idx_webhook_outbox_pending
    ON webhook_outbox (status, next_attempt_at)
    WHERE status IN ('PENDING', 'DELIVERING');

-- 13. Одноразовые короткоживущие opaque tickets для WebSocket PTY
CREATE TABLE ws_tickets (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    token_hash      TEXT NOT NULL UNIQUE,
    admin_user      TEXT NOT NULL,
    auth_session_id UUID NOT NULL REFERENCES auth_sessions(id) ON DELETE CASCADE,
    expires_at      TIMESTAMPTZ NOT NULL,
    redeemed_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_ws_tickets_expiry ON ws_tickets (expires_at);
