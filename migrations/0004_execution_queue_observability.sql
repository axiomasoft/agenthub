ALTER TABLE execution_jobs ADD COLUMN ingest_started_at TIMESTAMPTZ;

CREATE TABLE execution_node_events (
    node_id TEXT NOT NULL,
    event TEXT NOT NULL CHECK (event = 'lease_reclaimed'),
    total BIGINT NOT NULL CHECK (total >= 0),
    PRIMARY KEY (node_id, event)
);
