-- Shared account identity for CLI profiles and metered HTTP accounts.

CREATE TABLE accounts (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    kind                        TEXT NOT NULL CHECK (kind IN ('cli', 'api')),
    provider                    TEXT NOT NULL CHECK (length(provider) BETWEEN 1 AND 64),
    contract_tier               TEXT NOT NULL CHECK (contract_tier IN ('personal_subscription', 'workspace_enterprise', 'api_key_paid', 'local_self_hosted')),
    label                       TEXT NOT NULL UNIQUE,
    status                      TEXT NOT NULL DEFAULT 'ACTIVE'
                                CHECK (length(status) BETWEEN 1 AND 64),
    owner_tenant_id             UUID NULL,
    allowed_tenants             JSONB NOT NULL DEFAULT '[]'::jsonb,
    allow_shared_tenants        BOOLEAN NOT NULL DEFAULT false,
    allow_external_data_egress  BOOLEAN NOT NULL DEFAULT true,
    allowed_models              JSONB NOT NULL DEFAULT '[]'::jsonb,
    denied_models               JSONB NOT NULL DEFAULT '[]'::jsonb,
    cooldown_until              TIMESTAMPTZ NULL,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Переносим существующие CLI-аккаунты с сохранением их UUID.
INSERT INTO accounts (id, kind, provider, contract_tier, label, status, owner_tenant_id, allowed_tenants, allow_shared_tenants, allow_external_data_egress, allowed_models, denied_models, cooldown_until, created_at, updated_at)
SELECT id, 'cli', provider, contract_tier, email_label, status, owner_tenant_id, allowed_tenants, allow_shared_tenants, allow_external_data_egress, allowed_models, denied_models, cooldown_until, created_at, updated_at
FROM cli_accounts
ON CONFLICT (id) DO NOTHING;

ALTER TABLE cli_accounts
    ADD CONSTRAINT fk_cli_accounts_account FOREIGN KEY (id) REFERENCES accounts(id) ON DELETE CASCADE;

-- Динамические платные HTTP API-аккаунты (без фиктивного profile_dir!).
CREATE TABLE api_accounts (
    account_id                  UUID PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    adapter                     TEXT NOT NULL CHECK (length(adapter) BETWEEN 1 AND 64),
    origin                      TEXT NOT NULL CHECK (
                                    origin LIKE 'https://%'
                                    OR origin ~ '^http://(127\.0\.0\.1|localhost|\[::1\]|[a-zA-Z0-9_-]+)(:[0-9]+)?(/.*)?$'
                                ),
    secret_ref                  TEXT NOT NULL CHECK (secret_ref LIKE 'env:%' OR secret_ref LIKE 'file:%'),
    max_concurrency             INT NOT NULL DEFAULT 8 CHECK (max_concurrency BETWEEN 1 AND 256),
    timeout_secs                INT NOT NULL DEFAULT 180 CHECK (timeout_secs BETWEEN 5 AND 1200),
    max_cost_usd_per_job        NUMERIC(12, 6) NOT NULL DEFAULT 5.000000 CHECK (max_cost_usd_per_job > 0),
    daily_budget_usd            NUMERIC(12, 6) NULL CHECK (daily_budget_usd IS NULL OR daily_budget_usd > 0),
    active_inflight             INT NOT NULL DEFAULT 0 CHECK (active_inflight >= 0),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Перепривязываем requested_account_id на общую таблицу accounts, чтобы POST /v1/jobs принимал и CLI, и API account_id.
ALTER TABLE execution_jobs
    DROP CONSTRAINT IF EXISTS execution_jobs_requested_account_id_fkey,
    ADD CONSTRAINT execution_jobs_requested_account_id_fkey
        FOREIGN KEY (requested_account_id) REFERENCES accounts(id) ON DELETE RESTRICT,
    ADD COLUMN retry_after_at TIMESTAMPTZ NULL;

ALTER TABLE execution_jobs
    DROP CONSTRAINT execution_jobs_pinned_account_id_fkey,
    ADD FOREIGN KEY (pinned_account_id) REFERENCES accounts(id) ON DELETE RESTRICT;
ALTER TABLE execution_attempts
    DROP CONSTRAINT execution_attempts_account_id_fkey,
    ADD FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE RESTRICT,
    ADD COLUMN api_reserved_usd NUMERIC(12,6),
    ADD COLUMN api_cost_confirmed BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN api_slot_release_at TIMESTAMPTZ,
    ADD CHECK (api_slot_release_at IS NULL OR (api_reserved_usd IS NOT NULL AND status='UNKNOWN_OUTCOME')),
    ADD CHECK (api_reserved_usd IS NULL OR
        (api_reserved_usd > 0 AND account_id IS NOT NULL AND route_tier='http_fallback' AND dispatched_at IS NOT NULL));
ALTER TABLE attempt_usage_log
    DROP CONSTRAINT attempt_usage_log_account_id_fkey,
    ADD FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE RESTRICT;
ALTER TABLE account_model_policy
    DROP CONSTRAINT account_model_policy_account_id_fkey,
    ADD FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE;

-- CLI writers continue to own profile lifecycle and mirror common fields into accounts.
CREATE FUNCTION sync_cli_account_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM accounts WHERE id = OLD.id AND kind = 'cli';
        RETURN OLD;
    END IF;
    INSERT INTO accounts (id, kind, provider, contract_tier, label, status, owner_tenant_id,
        allowed_tenants, allow_shared_tenants, allow_external_data_egress, allowed_models,
        denied_models, cooldown_until, created_at, updated_at)
    VALUES (NEW.id, 'cli', NEW.provider, NEW.contract_tier, NEW.email_label, NEW.status,
        NEW.owner_tenant_id, NEW.allowed_tenants, NEW.allow_shared_tenants,
        NEW.allow_external_data_egress, NEW.allowed_models, NEW.denied_models,
        NEW.cooldown_until, NEW.created_at, NEW.updated_at)
    ON CONFLICT (id) DO UPDATE SET provider=excluded.provider, contract_tier=excluded.contract_tier,
        label=excluded.label, status=excluded.status, owner_tenant_id=excluded.owner_tenant_id,
        allowed_tenants=excluded.allowed_tenants, allow_shared_tenants=excluded.allow_shared_tenants,
        allow_external_data_egress=excluded.allow_external_data_egress,
        allowed_models=excluded.allowed_models, denied_models=excluded.denied_models,
        cooldown_until=excluded.cooldown_until, updated_at=excluded.updated_at
    WHERE accounts.kind = 'cli';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'CLI account identity belongs to an API account';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER cli_account_identity BEFORE INSERT OR UPDATE OF provider, contract_tier, email_label,
    status, owner_tenant_id, allowed_tenants, allow_shared_tenants, allow_external_data_egress,
    allowed_models, denied_models, cooldown_until ON cli_accounts
    FOR EACH ROW EXECUTE FUNCTION sync_cli_account_identity();
CREATE TRIGGER cli_account_identity_delete AFTER DELETE ON cli_accounts
    FOR EACH ROW EXECUTE FUNCTION sync_cli_account_identity();

CREATE TRIGGER api_accounts_revision AFTER INSERT OR DELETE OR UPDATE OF adapter, origin, secret_ref,
    max_concurrency, timeout_secs, max_cost_usd_per_job, daily_budget_usd ON api_accounts
    FOR EACH STATEMENT EXECUTE FUNCTION bump_catalog_revision();
CREATE TRIGGER api_account_identity_revision AFTER INSERT OR UPDATE OR DELETE ON accounts
    FOR EACH ROW WHEN (pg_trigger_depth() = 0) EXECUTE FUNCTION bump_catalog_revision();

CREATE VIEW effective_api_models AS
SELECT a.id AS account_id, a.owner_tenant_id, a.allowed_tenants, a.allow_shared_tenants AS shared,
       left(a.label,128) AS label, a.provider, m.model_id, m.display_name, m.sort_order,
       e.efforts AS allowed_efforts,
       CASE WHEN m.default_effort = ANY(e.efforts) THEN m.default_effort ELSE e.efforts[1] END AS default_effort,
       m.capabilities, jsonb_strip_nulls(jsonb_build_object(
           'currency', coalesce(m.pricing->>'currency','USD'),
           'input_per_million_usd', m.pricing->>'input_per_million_usd',
           'cached_input_per_million_usd', m.pricing->>'cached_input_per_million_usd',
           'output_per_million_usd', m.pricing->>'output_per_million_usd',
           'cache_write_30m_per_million_usd', m.pricing->'cache_write_30m_per_million_usd',
           'cache_write_12h_per_million_usd', m.pricing->'cache_write_12h_per_million_usd',
           'long_context_threshold_tokens', m.pricing->'long_context_threshold_tokens',
           'long_context_input_multiplier', m.pricing->'long_context_input_multiplier',
           'long_context_output_multiplier', m.pricing->'long_context_output_multiplier',
           'max_cost_usd', h.max_cost_usd_per_job::text
       )) AS pricing,
       m.quota_group, a.cooldown_until,
       CASE WHEN a.status IN ('AUTH_EXPIRED','PENDING_AUTH') THEN 'auth_expired'
            WHEN a.status='DISABLED' THEN 'disabled'
            WHEN a.status='COOLDOWN' OR a.cooldown_until > clock_timestamp() THEN 'cooldown'
            WHEN h.active_inflight >= h.max_concurrency THEN 'busy'
            ELSE 'ready' END AS availability
FROM accounts a JOIN api_accounts h ON h.account_id=a.id AND h.adapter=a.provider
JOIN provider_models m USING(provider)
LEFT JOIN account_model_policy p ON (p.account_id,p.provider,p.model_id)=(a.id,a.provider,m.model_id)
CROSS JOIN LATERAL (SELECT ARRAY(SELECT effort FROM unnest(m.allowed_efforts) WITH ORDINALITY AS v(effort,ord)
    WHERE (p.allowed_efforts IS NULL OR effort=ANY(p.allowed_efforts))
      AND (a.provider<>'gemini'
           OR effort IN ('low','medium','high')
           OR (effort='xhigh' AND m.model_id IN ('gemini-4-hydrogen','gemini-4-neon')))
    GROUP BY effort ORDER BY min(ord)) AS efforts) e
WHERE a.kind='api' AND a.allow_external_data_egress AND m.enabled AND coalesce(p.enabled,true)
    AND coalesce(m.capabilities->>'schema_mode','post_validate') <> 'native_file'
    AND m.capabilities @> '{"enforces_output_token_cap":true}'
    AND jsonb_typeof(m.pricing) = 'object'
    AND jsonb_typeof(m.pricing->'input_per_million_usd') = 'string'
    AND jsonb_typeof(m.pricing->'cached_input_per_million_usd') = 'string'
    AND jsonb_typeof(m.pricing->'output_per_million_usd') = 'string'
    AND m.pricing->>'input_per_million_usd' ~ '^[0-9]+([.][0-9]{1,6})?$'
    AND m.pricing->>'cached_input_per_million_usd' ~ '^[0-9]+([.][0-9]{1,6})?$'
    AND m.pricing->>'output_per_million_usd' ~ '^[0-9]+([.][0-9]{1,6})?$'
    AND NOT (a.denied_models ? m.model_id)
    AND (a.allowed_models='[]' OR a.allowed_models ? m.model_id)
    AND (cardinality(m.allowed_efforts)=0 OR cardinality(e.efforts)>0);

CREATE INDEX execution_attempts_api_dispatch ON execution_attempts (account_id, dispatched_at)
    WHERE api_reserved_usd IS NOT NULL;

CREATE INDEX execution_attempts_api_slot_expiry ON execution_attempts (account_id, api_slot_release_at)
    WHERE api_slot_release_at IS NOT NULL;

-- A disconnected client cannot prove the provider stopped. Keep the slot for the
-- maximum supported API timeout after the outcome becomes unknown, even after a restart.
CREATE FUNCTION release_api_slot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'UNKNOWN_OUTCOME' THEN
        NEW.api_slot_release_at := clock_timestamp() + interval '10 minutes';
    ELSE
        -- Match dispatch's lock order before the usage log takes its account FK lock.
        PERFORM 1 FROM accounts WHERE id=OLD.account_id FOR KEY SHARE;
        UPDATE api_accounts SET active_inflight=active_inflight-1 WHERE account_id=OLD.account_id;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER execution_attempts_release_api_slot BEFORE UPDATE OF status ON execution_attempts
    FOR EACH ROW WHEN (OLD.api_reserved_usd IS NOT NULL AND OLD.status='RUNNING' AND NEW.status<>'RUNNING')
    EXECUTE FUNCTION release_api_slot();

UPDATE catalog_state SET revision=revision+1, updated_at=clock_timestamp();
