-- Initial schema for the Distributed Job Scheduler
-- Applied automatically on first startup via SQLAlchemy's create_all()
-- This file is kept for reference and manual DB setup.

CREATE TYPE job_status AS ENUM (
    'PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'PARTIAL_FAILURE'
);

CREATE TYPE task_status AS ENUM (
    'PENDING', 'READY', 'RUNNING', 'SUCCEEDED', 'FAILED', 'RETRYING', 'CANCELLED'
);

CREATE TABLE IF NOT EXISTS jobs (
    id          VARCHAR PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    description TEXT,
    status      job_status NOT NULL DEFAULT 'PENDING',
    meta        JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tasks (
    id             VARCHAR PRIMARY KEY,
    job_id         VARCHAR NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    name           VARCHAR(255) NOT NULL,
    command        VARCHAR(1024) NOT NULL,
    args           JSONB,
    dependencies   TEXT[] NOT NULL DEFAULT '{}',
    status         task_status NOT NULL DEFAULT 'PENDING',
    retry_count    INTEGER NOT NULL DEFAULT 0,
    max_retries    INTEGER NOT NULL DEFAULT 3,
    retry_after    TIMESTAMPTZ,
    worker_id      VARCHAR(255),
    last_heartbeat TIMESTAMPTZ,
    result         JSONB,
    error          TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at     TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_tasks_job_id  ON tasks(job_id);
CREATE INDEX IF NOT EXISTS idx_tasks_status  ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_jobs_status   ON jobs(status);

-- Trigger to keep updated_at current
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_jobs_updated_at
    BEFORE UPDATE ON jobs
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

CREATE TRIGGER trg_tasks_updated_at
    BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();
