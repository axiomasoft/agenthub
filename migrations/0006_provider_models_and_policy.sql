-- Эталон DDL для Фазы 2 (axiomasoft/agenthub): migrations/0006_provider_models_and_policy.sql
-- Каталог моделей и допустимых reasoning efforts, сужение политик на аккаунт,
-- ревизия каталога, неизменяемый клиентский pin (отдельно от внутреннего pinned_account_id)
-- и разделение requested_model / reported_model.

CREATE TABLE provider_models (
    provider            TEXT NOT NULL
                        CHECK (provider IN ('agy', 'grok', 'codex', 'claude', 'gemini', 'openai', 'openai_compatible')),
    model_id            TEXT NOT NULL CHECK (length(trim(model_id)) > 0 AND left(model_id, 1) <> '-'),
    display_name        TEXT NOT NULL CHECK (length(trim(display_name)) > 0),
    allowed_efforts     TEXT[] NOT NULL DEFAULT '{}'
                        CHECK (allowed_efforts <@ ARRAY['none', 'low', 'medium', 'high', 'xhigh', 'max']::text[]),
    default_effort      TEXT NULL
                        CHECK (default_effort IS NULL OR default_effort = ANY(allowed_efforts)),
    capabilities        JSONB NOT NULL DEFAULT '{}'::jsonb,
    pricing             JSONB NULL,
    quota_group         TEXT NOT NULL CHECK (length(trim(quota_group)) > 0),
    enabled             BOOLEAN NOT NULL DEFAULT true,
    sort_order          INT NOT NULL DEFAULT 100,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (provider, model_id)
);

CREATE TABLE account_model_policy (
    account_id          UUID NOT NULL REFERENCES cli_accounts(id) ON DELETE CASCADE,
    provider            TEXT NOT NULL,
    model_id            TEXT NOT NULL,
    allowed_efforts     TEXT[] NULL
                        CHECK (allowed_efforts IS NULL OR allowed_efforts <@ ARRAY['none', 'low', 'medium', 'high', 'xhigh', 'max']::text[]),
    enabled             BOOLEAN NOT NULL DEFAULT true,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (account_id, provider, model_id),
    FOREIGN KEY (provider, model_id) REFERENCES provider_models(provider, model_id) ON DELETE CASCADE
);

-- Монотонный счётчик ревизии клиентского каталога (GET /v1/catalog).
CREATE TABLE catalog_state (
    id                  INT PRIMARY KEY CHECK (id = 1),
    revision            BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO catalog_state (id, revision) VALUES (1, 1) ON CONFLICT (id) DO NOTHING;

-- Неизменяемый клиентский выбор цели на execution_jobs (НЕ путать с внутренним lease pinned_account_id!).
ALTER TABLE execution_jobs
    ADD COLUMN requested_account_id UUID NULL REFERENCES cli_accounts(id) ON DELETE RESTRICT,
    ADD COLUMN requested_model      TEXT NULL,
    ADD COLUMN requested_effort     TEXT NULL
               CHECK (requested_effort IS NULL OR requested_effort IN ('none', 'low', 'medium', 'high', 'xhigh', 'max')),
    ADD COLUMN failover_policy      TEXT NOT NULL DEFAULT 'none'
               CHECK (failover_policy IN ('none', 'pool', 'pool_then_http')),
    ADD COLUMN previous_job_id      UUID NULL REFERENCES execution_jobs(id) ON DELETE RESTRICT,
    ADD COLUMN session_id           TEXT NULL CHECK (session_id IS NULL OR length(session_id) <= 128),
    ADD COLUMN result_sha256        TEXT NULL;

CREATE INDEX idx_execution_jobs_session
    ON execution_jobs (tenant_id, session_id, created_at DESC)
    WHERE session_id IS NOT NULL;

-- Разделяем запрошенную модель и фактически сообщённую CLI (для codex reported_model может быть NULL).
ALTER TABLE execution_attempts
    ADD COLUMN reported_model       TEXT NULL,
    ADD COLUMN resolved_effort      TEXT CHECK (resolved_effort IN ('none','low','medium','high','xhigh','max'));

-- Стартовый seed пилотных моделей (Antigravity, Grok, Codex) и активных 2026 API моделей.
INSERT INTO provider_models (provider, model_id, display_name, allowed_efforts, default_effort, capabilities, pricing, quota_group, enabled, sort_order) VALUES
    ('agy',    'gemini-4-neon',       'Neon',          ARRAY['low','medium','high','xhigh'],           'high',   '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":true,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":1048576,"max_output_tokens":65536}'::jsonb, NULL, 'gemini', true, 10),
    ('agy',    'gemini-4-carbon',     'Carbon',        ARRAY['low','medium','high'],                   'medium', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":true,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":1048576,"max_output_tokens":65536}'::jsonb, NULL, 'gemini', true, 30),
    ('agy',    'gemini-4-hydrogen',   'Hydrogen',      ARRAY['low','medium','high','xhigh'],           'medium', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":true,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":1048576,"max_output_tokens":65536}'::jsonb, NULL, 'gemini', true, 40),
    ('grok',   'grok-4.7',            'Grok 4.7',      ARRAY['low','medium','high'],                   'high',   '{"schema_mode":"native_inline","max_native_schema_bytes":32768,"fallback_schema_mode":"post_validate","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false}'::jsonb, NULL, 'grok',   true, 10),
    ('grok',   'grok-4.7-build-fast', 'Grok 4.7 Fast', ARRAY['low','medium','high'],                   'medium', '{"schema_mode":"native_inline","max_native_schema_bytes":32768,"fallback_schema_mode":"post_validate","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false}'::jsonb, NULL, 'grok',   true, 20),
    ('grok',   'grok-4.6',            'Grok 4.6',      ARRAY['low','medium','high'],                   'medium', '{"schema_mode":"native_inline","max_native_schema_bytes":32768,"fallback_schema_mode":"post_validate","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false}'::jsonb, NULL, 'grok',   true, 30),
    ('codex',  'gpt-6.2-astra',       'GPT-6.2 Astra', ARRAY['none','low','medium','high','xhigh','max'], 'high', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":1000000,"max_output_tokens":128000}'::jsonb, NULL, 'codex',  true, 10),
    ('codex',  'gpt-6.2-sol',         'GPT-6.2 Sol',   ARRAY['none','low','medium','high','xhigh'],       'high', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, NULL, 'codex',  true, 15),
    ('codex',  'gpt-6.1-sol',         'GPT-6.1 Sol',   ARRAY['none','low','medium','high','xhigh'],       'high', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, NULL, 'codex',  true, 20),
    ('codex',  'gpt-6.1-terra',       'GPT-6.1 Terra', ARRAY['none','low','medium','high','xhigh'],       'high', '{"schema_mode":"native_file","max_native_schema_bytes":262144,"normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":false,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, NULL, 'codex',  true, 30),
    ('openai', 'gpt-6-luna',          'GPT-6 Luna',    ARRAY['none','low','medium','high'],               'medium', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, '{"currency":"USD","input_per_million_usd":"0.25","cached_input_per_million_usd":"0.025","cache_write_30m_per_million_usd":"0.25","cache_write_12h_per_million_usd":"0.25","output_per_million_usd":"2.00"}'::jsonb, 'openai', true, 10),
    ('openai', 'gpt-6.1-terra',       'GPT-6.1 Terra', ARRAY['none','low','medium','high','xhigh'],       'medium', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, '{"currency":"USD","input_per_million_usd":"0.75","cached_input_per_million_usd":"0.075","cache_write_30m_per_million_usd":"0.75","cache_write_12h_per_million_usd":"0.75","output_per_million_usd":"4.50"}'::jsonb, 'openai', true, 20),
    ('openai', 'gpt-6.1-sol',         'GPT-6.1 Sol',   ARRAY['none','low','medium','high','xhigh'],       'high', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, '{"currency":"USD","input_per_million_usd":"1.75","cached_input_per_million_usd":"0.175","cache_write_30m_per_million_usd":"1.75","cache_write_12h_per_million_usd":"1.75","output_per_million_usd":"14.00"}'::jsonb, 'openai', false, 30),
    ('openai', 'gpt-6.2-sol',         'GPT-6.2 Sol',   ARRAY['none','low','medium','high','xhigh'],       'high', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":400000,"max_output_tokens":128000}'::jsonb, '{"currency":"USD","input_per_million_usd":"2.50","cached_input_per_million_usd":"0.25","cache_write_30m_per_million_usd":"2.50","cache_write_12h_per_million_usd":"2.50","output_per_million_usd":"15.00","long_context_threshold_tokens":272000,"long_context_input_multiplier":"2.0","long_context_output_multiplier":"1.5"}'::jsonb, 'openai', true, 40),
    ('openai', 'gpt-6.2-astra',       'GPT-6.2 Astra', ARRAY['none','low','medium','high','xhigh','max'], 'high', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":false,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":1000000,"max_output_tokens":128000}'::jsonb, '{"currency":"USD","input_per_million_usd":"15.00","cached_input_per_million_usd":"1.50","cache_write_30m_per_million_usd":"15.00","cache_write_12h_per_million_usd":"15.00","output_per_million_usd":"120.00","long_context_threshold_tokens":272000,"long_context_input_multiplier":"2.0","long_context_output_multiplier":"1.5"}'::jsonb, 'openai', true, 50),
    ('gemini', 'gemini-4-hydrogen',   'Gemini 4 Hydrogen', ARRAY['low','medium','high','xhigh'],       'medium', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":true,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":1048576,"max_output_tokens":65536}'::jsonb, '{"currency":"USD","input_per_million_usd":"0.50","cached_input_per_million_usd":"0.05","cache_write_30m_per_million_usd":"0.50","cache_write_12h_per_million_usd":"0.50","output_per_million_usd":"3.00"}'::jsonb, 'gemini', true, 10),
    ('gemini', 'gemini-4-neon',       'Gemini 4 Neon', ARRAY['low','medium','high','xhigh'],           'high', '{"schema_mode":"native_inline","normalized_files":true,"raw_pdf_vision":true,"supports_attachments":true,"enforces_output_token_cap":true,"context_window_tokens":1048576,"max_output_tokens":65536}'::jsonb, '{"currency":"USD","input_per_million_usd":"2.00","cached_input_per_million_usd":"0.20","cache_write_30m_per_million_usd":"2.00","cache_write_12h_per_million_usd":"2.00","output_per_million_usd":"12.00","long_context_threshold_tokens":200000,"long_context_input_multiplier":"2.0","long_context_output_multiplier":"1.5"}'::jsonb, 'gemini', true, 20)
ON CONFLICT (provider, model_id) DO NOTHING;

-- Keep the built-in presets routable after upgrading an existing installation.
INSERT INTO provider_models(provider, model_id, display_name, allowed_efforts, default_effort, capabilities, quota_group)
VALUES ('claude','sonnet','Sonnet','{low,medium,high}','high',
        '{"schema_mode":"native_inline","max_native_schema_bytes":32768,"fallback_schema_mode":"post_validate","supports_attachments":true,"normalized_files":true}', 'claude'),
       ('gemini','gemini-2.5-pro','Gemini 2.5 Pro','{low,medium,high}','high',
        '{"schema_mode":"post_validate","supports_attachments":true,"normalized_files":true}', 'gemini');

CREATE FUNCTION bump_catalog_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE catalog_state SET revision = revision + 1, updated_at = clock_timestamp() WHERE id = 1;
    RETURN NULL;
END $$;
CREATE TRIGGER provider_models_revision AFTER INSERT OR UPDATE OR DELETE ON provider_models
    FOR EACH STATEMENT EXECUTE FUNCTION bump_catalog_revision();
CREATE TRIGGER account_model_policy_revision AFTER INSERT OR UPDATE OR DELETE ON account_model_policy
    FOR EACH STATEMENT EXECUTE FUNCTION bump_catalog_revision();
CREATE TRIGGER cli_accounts_revision AFTER INSERT OR DELETE OR UPDATE OF provider, email_label,
    node_id, allowed_models, denied_models, metadata, owner_tenant_id, allowed_tenants,
    allow_shared_tenants, contract_tier, status, cooldown_until ON cli_accounts
    FOR EACH STATEMENT EXECUTE FUNCTION bump_catalog_revision();

CREATE VIEW effective_account_models AS
SELECT a.id AS account_id, a.node_id, a.owner_tenant_id, a.allowed_tenants,
       (a.allow_shared_tenants AND a.contract_tier <> 'personal_subscription') AS shared,
       left(a.email_label,128) AS label, a.provider, m.model_id, m.display_name, m.sort_order,
       e.efforts AS allowed_efforts,
       CASE WHEN m.default_effort = ANY(e.efforts) THEN m.default_effort ELSE e.efforts[1] END AS default_effort,
       m.capabilities, NULL::jsonb AS pricing, m.quota_group, greatest(a.cooldown_until,q.cooldown_until) AS cooldown_until,
       CASE WHEN a.status IN ('AUTH_EXPIRED','PENDING_AUTH') THEN 'auth_expired'
            WHEN a.status='DISABLED' THEN 'disabled'
            WHEN a.status='COOLDOWN' OR greatest(a.cooldown_until,q.cooldown_until) > clock_timestamp() THEN 'cooldown'
            WHEN EXISTS(SELECT FROM account_leases l WHERE l.account_id=a.id AND l.state IN ('ACTIVE','RECLAIMING')) THEN 'busy'
            ELSE 'ready' END AS availability
FROM cli_accounts a JOIN provider_models m USING(provider)
LEFT JOIN account_model_policy p ON (p.account_id,p.provider,p.model_id)=(a.id,a.provider,m.model_id)
LEFT JOIN LATERAL (SELECT max(w.cooldown_until) AS cooldown_until FROM account_quota_windows w
    WHERE w.account_id=a.id AND w.model_group=m.quota_group) q ON true
CROSS JOIN LATERAL (SELECT ARRAY(SELECT effort FROM unnest(m.allowed_efforts) WITH ORDINALITY AS v(effort,ord)
    WHERE (p.allowed_efforts IS NULL OR effort=ANY(p.allowed_efforts))
    AND (a.metadata->>'max_reasoning_effort' IS NULL OR
         array_position(ARRAY['none','low','medium','high','xhigh','max'], effort) <=
         array_position(ARRAY['none','low','medium','high','xhigh','max'], a.metadata->>'max_reasoning_effort'))
    GROUP BY effort ORDER BY min(ord)) AS efforts) e
WHERE a.provider <> 'openai_compatible' AND m.enabled AND coalesce(p.enabled,true)
  AND NOT (a.denied_models ? m.model_id)
  AND (a.allowed_models = '[]' OR a.allowed_models ? m.model_id)
  AND (cardinality(m.allowed_efforts)=0 OR cardinality(e.efforts)>0);

-- An accepted submission can be replayed after the source file or parent result expires.
ALTER TABLE execution_jobs ADD COLUMN request_body_sha256 TEXT CHECK (request_body_sha256 ~ '^[a-f0-9]{64}$');
CREATE INDEX execution_jobs_previous_job ON execution_jobs(previous_job_id) WHERE previous_job_id IS NOT NULL;

-- Existing v1 manifests retain their effective pre-catalog routing consent.
UPDATE execution_jobs SET failover_policy='pool_then_http';
CREATE FUNCTION catalog_permits_attempt(account uuid, tenant uuid, node text, model text, effort text)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS(SELECT FROM effective_account_models e WHERE e.account_id=account
        AND e.model_id=model AND ((effort IS NULL AND cardinality(e.allowed_efforts)=0) OR effort=ANY(e.allowed_efforts))
        AND e.node_id=node AND e.availability IN ('ready','busy')
        AND (e.owner_tenant_id=tenant OR e.allowed_tenants ? tenant::text OR e.shared))
$$;

CREATE FUNCTION protect_job_request() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.requested_account_id,NEW.requested_model,NEW.requested_effort,NEW.failover_policy,
           NEW.previous_job_id,NEW.session_id,NEW.request_sha256,NEW.request_body_sha256)
       IS DISTINCT FROM ROW(OLD.requested_account_id,OLD.requested_model,OLD.requested_effort,OLD.failover_policy,
           OLD.previous_job_id,OLD.session_id,OLD.request_sha256,OLD.request_body_sha256) THEN
        RAISE EXCEPTION 'accepted job request is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER execution_jobs_immutable_request BEFORE UPDATE OF requested_account_id,requested_model,
    requested_effort,failover_policy,previous_job_id,session_id,request_sha256,request_body_sha256 ON execution_jobs
    FOR EACH ROW EXECUTE FUNCTION protect_job_request();
