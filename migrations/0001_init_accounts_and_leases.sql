-- 0001_init_accounts_and_leases.sql
-- PostgreSQL 17: реестр аккаунтов, единая таблица владения account_leases (work/login/refresh/probe),
-- квотные окна по (account_id, model_group) с quota_scope_id, auth_sessions.

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;

-- 1. Реестр CLI-аккаунтов и политик допуска (EligibilityMatrix)
-- ВАЖНО: API-ключи и OAuth-токены здесь НЕ хранятся! Для HTTP-резервов используется secret_ref.
-- Для записываемых CLI-профилей в v1: max_concurrency = 1, уникальность profile_dir на node_id.
CREATE TABLE cli_accounts (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider                    TEXT NOT NULL CHECK (provider IN ('agy', 'codex', 'claude', 'gemini', 'openai_compatible')),
    contract_tier               TEXT NOT NULL CHECK (contract_tier IN ('personal_subscription', 'workspace_enterprise', 'api_key_paid', 'local_self_hosted')),
    email_label                 TEXT NOT NULL UNIQUE,
    node_id                     TEXT NOT NULL,
    profile_dir                 TEXT NOT NULL,
    secret_ref                  TEXT,
    status                      TEXT NOT NULL DEFAULT 'PENDING_AUTH'
                                CHECK (status IN ('PENDING_AUTH', 'ACTIVE', 'COOLDOWN', 'AUTH_EXPIRED', 'DISABLED')),

    -- Матрица допуска (ToS / мультиарендность / egress)
    owner_tenant_id             UUID,
    allowed_tenants             JSONB NOT NULL DEFAULT '[]'::jsonb,
    allow_shared_tenants        BOOLEAN NOT NULL DEFAULT false,
    allow_auto_failover_on_429  BOOLEAN NOT NULL DEFAULT false,
    allow_background_probe      BOOLEAN NOT NULL DEFAULT false,
    allow_external_data_egress  BOOLEAN NOT NULL DEFAULT true,
    default_quota_scope_id      TEXT NOT NULL,
    allowed_models              JSONB NOT NULL DEFAULT '[]'::jsonb,
    denied_models               JSONB NOT NULL DEFAULT '[]'::jsonb,

    -- В v1 для записываемых CLI-профилей (agy/codex/claude/gemini) max_concurrency строго 1
    max_concurrency             INT NOT NULL DEFAULT 1
                                CHECK (
                                    max_concurrency >= 1
                                    AND (provider = 'openai_compatible' OR max_concurrency = 1)
                                ),
    lease_generation            BIGINT NOT NULL DEFAULT 0,
    auth_generation             BIGINT NOT NULL DEFAULT 0,

    cooldown_until              TIMESTAMPTZ,
    cooldown_reason             TEXT,
    last_dispatched_at          TIMESTAMPTZ,
    metadata                    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Защита от двух аккаунтов, указывающих на один каталог профиля на одном узле
    CONSTRAINT uq_cli_accounts_node_profile UNIQUE (node_id, profile_dir)
);

CREATE INDEX idx_cli_accounts_dispatch
    ON cli_accounts (node_id, provider, status, cooldown_until);

-- 2. Единая таблица владения профилем с fencing generation.
-- Сериализует ВСЕ операции на профиле: work, login, refresh, probe!
-- Удаление аккаунта с активным/отзываемым lease запрещено (ON DELETE RESTRICT).
CREATE TABLE account_leases (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id      UUID NOT NULL REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    slot            INT NOT NULL DEFAULT 0 CHECK (slot = 0),
    lease_purpose   TEXT NOT NULL CHECK (lease_purpose IN ('work', 'login', 'refresh', 'probe')),
    job_id          UUID,            -- NOT NULL для lease_purpose = 'work'
    auth_session_id UUID,            -- NOT NULL для lease_purpose IN ('login', 'refresh')
    owner_instance  TEXT NOT NULL,
    node_id         TEXT NOT NULL,
    cgroup_path     TEXT,            -- обязателен при cgroup_mode='strict_v2'; NULL допустим только в 'fallback_pgroup' (Compose/dev)
    process_pgid    INT,
    process_start_ticks BIGINT,      -- /proc/<pid>/stat field 22 для защиты от PID reuse в fallback_pgroup
    generation      BIGINT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'ACTIVE'
                    CHECK (state IN ('ACTIVE', 'RECLAIMING', 'RELEASED', 'RECLAIMED')),
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    released_at     TIMESTAMPTZ,

    UNIQUE (id, job_id, account_id),
    CHECK (
        (lease_purpose = 'work' AND job_id IS NOT NULL AND auth_session_id IS NULL)
        OR (lease_purpose IN ('login', 'refresh') AND auth_session_id IS NOT NULL AND job_id IS NULL)
        OR (lease_purpose = 'probe' AND job_id IS NULL AND auth_session_id IS NULL)
    )
);

-- Гарантия PostgreSQL: ровно один активный или отзываемый владелец слота (account_id, slot=0)
CREATE UNIQUE INDEX uq_account_leases_active_slot
    ON account_leases (account_id, slot)
    WHERE state IN ('ACTIVE', 'RECLAIMING');

CREATE INDEX idx_account_leases_expiry
    ON account_leases (node_id, state, expires_at);

-- 3. Окна квот по (account_id, model_group, window_seconds) с собственной областью quota_scope_id
-- Позволяет одному аккаунту agy независимо отслеживать корзины 'gemini' и 'claude_gpt'!
CREATE TABLE account_quota_windows (
    account_id              UUID NOT NULL REFERENCES cli_accounts(id) ON DELETE CASCADE,
    model_group             TEXT NOT NULL,
    window_seconds          INT NOT NULL CHECK (window_seconds BETWEEN 60 AND 2678400),
    quota_scope_id          TEXT NOT NULL,
    window_state            TEXT NOT NULL DEFAULT 'UNKNOWN'
                            CHECK (window_state IN ('UNKNOWN', 'NOT_APPLICABLE', 'ACTIVE')),
    window_generation       BIGINT NOT NULL DEFAULT 1,
    provider_reported_used  DOUBLE PRECISION NOT NULL DEFAULT 0.0
                            CHECK (provider_reported_used >= 0.0 AND provider_reported_used <= 1.0),
    estimated_delta         DOUBLE PRECISION NOT NULL DEFAULT 0.0
                            CHECK (estimated_delta >= 0.0),
    resets_at               TIMESTAMPTZ,
    cooldown_until          TIMESTAMPTZ,
    cooldown_reason         TEXT,
    last_probed_at          TIMESTAMPTZ,
    is_allowed              BOOLEAN NOT NULL DEFAULT true,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, model_group, window_seconds)
);

CREATE INDEX idx_quota_windows_scope
    ON account_quota_windows (quota_scope_id, cooldown_until);

-- 4. Сессии удалённой headless OAuth-активации (владение профилем проходит через account_leases!)
CREATE TABLE auth_sessions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id          UUID NOT NULL REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    node_id             TEXT NOT NULL,
    initiated_by        TEXT NOT NULL,
    flow_type           TEXT NOT NULL CHECK (flow_type IN ('device_code', 'loopback_relay', 'pty_code_paste')),
    auth_url            TEXT,
    user_code           TEXT,
    callback_port       INT CHECK (callback_port IS NULL OR callback_port IN (1455, 1457)),
    expected_state_hash TEXT,
    state               TEXT NOT NULL DEFAULT 'STARTING'
                        CHECK (state IN ('STARTING', 'WAITING_USER', 'COMPLETING', 'SUCCEEDED', 'FAILED', 'EXPIRED', 'CANCELLED')),
    error_code          TEXT,
    expires_at          TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ
);

CREATE UNIQUE INDEX uq_auth_sessions_active_account
    ON auth_sessions (account_id)
    WHERE state IN ('STARTING', 'WAITING_USER', 'COMPLETING');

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
    UNIQUE (attempt_id, call_index)
);

CREATE INDEX idx_attempt_usage_log_reconcile
    ON attempt_usage_log (account_id, model_group, created_at)
    WHERE account_id IS NOT NULL;
