SET LOCAL lock_timeout = '5s';
ALTER TABLE agent_presets
    ADD COLUMN capability_packs       JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN validators             JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN validator_config       JSONB NULL,
    ADD COLUMN repair_prompt_template TEXT  NULL;
ALTER TABLE agent_presets
    ADD CONSTRAINT agent_presets_capability_packs_array CHECK (jsonb_typeof(capability_packs) = 'array'),
    ADD CONSTRAINT agent_presets_validators_array       CHECK (jsonb_typeof(validators) = 'array'),
    ADD CONSTRAINT agent_presets_validator_config_size  CHECK (validator_config IS NULL OR octet_length(validator_config::text) <= 32768),
    ADD CONSTRAINT agent_presets_repair_prompt_len      CHECK (repair_prompt_template IS NULL OR octet_length(repair_prompt_template) <= 4096);
-- Backfill (immutable версии мутируются осознанно: семантика сохраняется — smeta -> json_schema; доменная валидация уходит во внешний валидатор хоста)
UPDATE agent_presets
   SET capability_packs = '["document-analysis"]'::jsonb,
       validators       = '[{"kind":"json_schema"}]'::jsonb
 WHERE slug = 'structured-document-auditor' OR enable_smeta_validator = true;
ALTER TABLE uploaded_files ADD COLUMN container_profile_id TEXT NULL;
