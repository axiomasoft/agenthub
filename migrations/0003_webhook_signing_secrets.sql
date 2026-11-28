-- Keep server-generated signing keys available to outbox workers on every node.
CREATE TABLE webhook_signing_secrets (
    endpoint_id UUID PRIMARY KEY REFERENCES webhook_endpoints(id) ON DELETE CASCADE,
    secret      TEXT NOT NULL CHECK (secret ~ '^[0-9a-f]{64}$')
);
