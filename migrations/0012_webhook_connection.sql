-- Legacy Agelto registrations used a sole canonical connection query parameter.
-- Keep endpoint IDs, signing secrets and pending delivery IDs unchanged.
ALTER TABLE webhook_endpoints ADD COLUMN connection_id text NOT NULL DEFAULT 'default'
    CHECK (connection_id COLLATE "C" ~ '^[a-z0-9][a-z0-9_-]{0,63}$');
UPDATE webhook_endpoints
SET connection_id = split_part(url, '?connection=', 2)
WHERE url COLLATE "C" ~ '^[^?#]+[?]connection=[a-z0-9][a-z0-9_-]{0,63}$';
