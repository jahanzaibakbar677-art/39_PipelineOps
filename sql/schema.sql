-- PipelineOps persistence schema.
-- Applied idempotently with CREATE TABLE IF NOT EXISTS.

CREATE TABLE IF NOT EXISTS workflows (
    workflow_id     TEXT PRIMARY KEY,
    description     TEXT,
    task_count      INTEGER NOT NULL,
    registered_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id     TEXT NOT NULL,
    trigger_type    TEXT NOT NULL DEFAULT 'manual',   -- manual | scheduled
    state           TEXT NOT NULL,                     -- pending/running/success/failed/partial_failure
    started_at      TEXT NOT NULL,
    ended_at        TEXT,
    duration_seconds REAL,
    params_json     TEXT,
    FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id)
);

CREATE TABLE IF NOT EXISTS task_runs (
    task_run_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id          INTEGER NOT NULL,
    task_id         TEXT NOT NULL,
    state           TEXT NOT NULL,                     -- pending/running/success/failed/skipped
    attempts        INTEGER NOT NULL DEFAULT 0,
    started_at      TEXT,
    ended_at        TEXT,
    duration_seconds REAL,
    error           TEXT,
    result_json     TEXT,
    FOREIGN KEY (run_id) REFERENCES workflow_runs (run_id)
);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
    job_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id     TEXT NOT NULL,
    schedule_type   TEXT NOT NULL,                     -- once | cron
    schedule_value  TEXT NOT NULL,                      -- ISO datetime | cron expression
    params_json     TEXT,
    enabled         INTEGER NOT NULL DEFAULT 1,
    last_run_at     TEXT,
    next_run_at     TEXT,
    created_at      TEXT NOT NULL,
    FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id)
);

CREATE INDEX IF NOT EXISTS idx_task_runs_run_id ON task_runs (run_id);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_workflow_id ON workflow_runs (workflow_id);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_workflow_id ON scheduled_jobs (workflow_id);
