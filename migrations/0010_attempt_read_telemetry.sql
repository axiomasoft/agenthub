-- Existing attempts have no observations. Never backfill them with zero.
ALTER TABLE execution_attempts
    ADD COLUMN tool_calls_count BIGINT CHECK (tool_calls_count >= 0),
    ADD COLUMN read_attachment_ids UUID[];
