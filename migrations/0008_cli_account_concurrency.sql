-- 0008_cli_account_concurrency.sql
-- Поддержка настраиваемой параллельности (max_concurrency 1..=8) для CLI-аккаунтов
-- с послотовым распределением account_leases (slot 0..max_concurrency-1) и per-attempt изоляцией профиля.

ALTER TABLE cli_accounts
    DROP CONSTRAINT IF EXISTS cli_accounts_check;

ALTER TABLE cli_accounts
    ADD CONSTRAINT cli_accounts_check CHECK (
        max_concurrency >= 1
        AND (
            provider = 'openai_compatible'
            OR max_concurrency <= 8
        )
    );

ALTER TABLE account_leases
    DROP CONSTRAINT IF EXISTS account_leases_slot_check;

ALTER TABLE account_leases
    ADD CONSTRAINT account_leases_slot_check CHECK (slot >= 0 AND slot < 64);
