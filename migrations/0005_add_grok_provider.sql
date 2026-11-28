-- 0005_add_grok_provider.sql
-- Add 'grok' as a first-class CLI provider in cli_accounts.

ALTER TABLE cli_accounts DROP CONSTRAINT IF EXISTS cli_accounts_provider_check;
ALTER TABLE cli_accounts ADD CONSTRAINT cli_accounts_provider_check
    CHECK (provider IN ('agy', 'codex', 'claude', 'gemini', 'grok', 'openai_compatible'));
