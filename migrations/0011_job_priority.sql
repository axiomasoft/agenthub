-- Add explicit bounded priority column for queue ordering (`extraction > screening`).
ALTER TABLE execution_jobs
    ADD COLUMN priority SMALLINT NOT NULL DEFAULT 0 CHECK (priority BETWEEN -100 AND 100);

DROP INDEX IF EXISTS idx_execution_jobs_queue;
CREATE INDEX idx_execution_jobs_queue
    ON execution_jobs (node_id, status, priority DESC, created_at, id);
