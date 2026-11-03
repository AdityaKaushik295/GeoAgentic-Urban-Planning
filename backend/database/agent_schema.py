"""SQL for the agent tables. Imported by db.py so that db.connect() creates them with everything else."""

AGENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_jobs (
    event_id       TEXT PRIMARY KEY,
    priority_score REAL NOT NULL,
    status         TEXT NOT NULL,          -- queued | running | done | failed
    queued_at      TEXT NOT NULL,
    started_at     TEXT,
    finished_at    TEXT,
    attempts       INTEGER NOT NULL DEFAULT 0,
    error          TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON agent_jobs(status, priority_score);

CREATE TABLE IF NOT EXISTS orchestrations (
    orchestration_id TEXT PRIMARY KEY,
    event_id         TEXT NOT NULL UNIQUE,
    status           TEXT NOT NULL,        -- running | completed | failed
    routing_json     TEXT,                 -- which agents were selected / skipped, and why
    final_json       TEXT,                 -- the coordinator's recommendation
    started_at       TEXT NOT NULL,
    finished_at      TEXT,
    duration_ms      REAL,
    error            TEXT
);

CREATE TABLE IF NOT EXISTS agent_runs (
    run_id           TEXT PRIMARY KEY,
    orchestration_id TEXT NOT NULL,
    event_id         TEXT NOT NULL,
    agent            TEXT NOT NULL,        -- road | water | traffic | coordinator
    role             TEXT NOT NULL,        -- specialist | coordinator
    status           TEXT NOT NULL,        -- running | completed | failed
    reasoning        TEXT,                 -- gemini | rules | rules_fallback
    model            TEXT,
    input_json       TEXT,
    output_json      TEXT,
    started_at       TEXT NOT NULL,
    finished_at      TEXT,
    duration_ms      REAL,
    llm_calls        INTEGER NOT NULL DEFAULT 0,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS idx_runs_orch ON agent_runs(orchestration_id);

CREATE TABLE IF NOT EXISTS agent_steps (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    orchestration_id TEXT NOT NULL,
    run_id           TEXT,                 -- NULL for orchestration-level steps (routing, handoffs)
    ts               TEXT NOT NULL,
    kind             TEXT NOT NULL,        -- routing | tool_call | llm_call | handoff | error
    name             TEXT,
    payload_json     TEXT,
    duration_ms      REAL
);
CREATE INDEX IF NOT EXISTS idx_steps_orch ON agent_steps(orchestration_id, id);
"""

AGENT_TABLES = ["agent_steps", "agent_runs", "orchestrations", "agent_jobs"]