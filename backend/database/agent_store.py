"""
Persistence for the agent layer: the job queue, orchestrations, agent runs and execution steps.
Everything the Agent Collaboration page shows is read from these tables.

Command line:
    python -m backend.database.agent_store            # queue counts and the latest orchestrations
    python -m backend.database.agent_store REQ_00042  # full timeline of one orchestration
"""
import json
import sys

from backend.database import db


def _j(obj):
    return json.dumps(obj, default=str) if obj is not None else None


def _load(text):
    return json.loads(text) if text else None


# ------------------------------------------------------------------ job queue
def enqueue_job(conn, event_id: str, priority_score: float) -> bool:
    """True if the job was newly queued (a replayed event is ignored)."""
    cur = conn.execute("INSERT OR IGNORE INTO agent_jobs (event_id, priority_score, status, queued_at) "
                       "VALUES (?, ?, 'queued', ?)", (event_id, priority_score, db.now_iso()))
    return cur.rowcount == 1


def requeue_running(conn) -> int:
    """After a crash, jobs left in 'running' go back to the queue."""
    cur = conn.execute("UPDATE agent_jobs SET status='queued' WHERE status='running'")
    conn.commit()
    return cur.rowcount


def claim_next_job(conn):
    """Take the highest-priority queued job and mark it running."""
    row = conn.execute("SELECT event_id, priority_score, attempts FROM agent_jobs WHERE status='queued' "
                       "ORDER BY priority_score DESC, queued_at LIMIT 1").fetchone()
    if row is None:
        return None
    conn.execute("UPDATE agent_jobs SET status='running', started_at=?, attempts=attempts+1 WHERE event_id=?",
                 (db.now_iso(), row["event_id"]))
    conn.commit()
    return {"event_id": row["event_id"], "priority_score": row["priority_score"], "attempts": row["attempts"] + 1}


def finish_job(conn, event_id: str, status: str, error: str | None = None):
    conn.execute("UPDATE agent_jobs SET status=?, finished_at=?, error=? WHERE event_id=?",
                 (status, db.now_iso(), error, event_id))
    conn.commit()


def job_counts(conn) -> dict:
    counts = {"queued": 0, "running": 0, "done": 0, "failed": 0}
    for r in conn.execute("SELECT status, COUNT(*) n FROM agent_jobs GROUP BY status"):
        counts[r["status"]] = r["n"]
    return counts


# ------------------------------------------------------------------ orchestrations, runs, steps
def start_orchestration(conn, orchestration_id: str, event_id: str, routing: dict):
    conn.execute("INSERT INTO orchestrations (orchestration_id, event_id, status, routing_json, started_at) "
                 "VALUES (?, ?, 'running', ?, ?)", (orchestration_id, event_id, _j(routing), db.now_iso()))
    conn.commit()


def finish_orchestration(conn, orchestration_id: str, status: str, final=None, error=None):
    row = conn.execute("SELECT started_at FROM orchestrations WHERE orchestration_id=?", (orchestration_id,)).fetchone()
    now = db.now_iso()
    from datetime import datetime
    duration = (datetime.fromisoformat(now) - datetime.fromisoformat(row["started_at"])).total_seconds() * 1000
    conn.execute("UPDATE orchestrations SET status=?, final_json=?, finished_at=?, duration_ms=?, error=? "
                 "WHERE orchestration_id=?", (status, _j(final), now, round(duration, 1), error, orchestration_id))
    conn.commit()


def delete_orchestration(conn, event_id: str):
    """Remove an earlier (failed or interrupted) attempt so the event can be run again."""
    row = conn.execute("SELECT orchestration_id FROM orchestrations WHERE event_id=?", (event_id,)).fetchone()
    if row:
        oid = row["orchestration_id"]
        for table in ("agent_steps", "agent_runs", "orchestrations"):
            conn.execute(f"DELETE FROM {table} WHERE orchestration_id=?", (oid,))
        conn.commit()


def start_run(conn, run_id, orchestration_id, event_id, agent, role, input_obj):
    conn.execute("INSERT INTO agent_runs (run_id, orchestration_id, event_id, agent, role, status, input_json, started_at) "
                 "VALUES (?, ?, ?, ?, ?, 'running', ?, ?)",
                 (run_id, orchestration_id, event_id, agent, role, _j(input_obj), db.now_iso()))
    conn.commit()


def finish_run(conn, run_id, status, reasoning=None, model=None, output=None, llm_calls=0, error=None):
    row = conn.execute("SELECT started_at FROM agent_runs WHERE run_id=?", (run_id,)).fetchone()
    now = db.now_iso()
    from datetime import datetime
    duration = (datetime.fromisoformat(now) - datetime.fromisoformat(row["started_at"])).total_seconds() * 1000
    conn.execute("UPDATE agent_runs SET status=?, reasoning=?, model=?, output_json=?, finished_at=?, duration_ms=?, "
                 "llm_calls=?, error=? WHERE run_id=?",
                 (status, reasoning, model, _j(output), now, round(duration, 1), llm_calls, error, run_id))
    conn.commit()


def add_step(conn, orchestration_id, run_id, kind, name, payload=None, duration_ms=None):
    conn.execute("INSERT INTO agent_steps (orchestration_id, run_id, ts, kind, name, payload_json, duration_ms) "
                 "VALUES (?, ?, ?, ?, ?, ?, ?)",
                 (orchestration_id, run_id, db.now_iso(), kind, name, _j(payload),
                  round(duration_ms, 1) if duration_ms is not None else None))
    conn.commit()


# ------------------------------------------------------------------ reading (used by the dashboard API)
def get_orchestration(conn, event_id: str) -> dict | None:
    o = conn.execute("SELECT * FROM orchestrations WHERE event_id=?", (event_id,)).fetchone()
    if o is None:
        return None
    oid = o["orchestration_id"]
    runs = [{**dict(r), "input": _load(r["input_json"]), "output": _load(r["output_json"])}
            for r in conn.execute("SELECT * FROM agent_runs WHERE orchestration_id=? ORDER BY started_at", (oid,))]
    for r in runs:
        r.pop("input_json"), r.pop("output_json")
    steps = [{**dict(s), "payload": _load(s["payload_json"])}
             for s in conn.execute("SELECT * FROM agent_steps WHERE orchestration_id=? ORDER BY id", (oid,))]
    for s in steps:
        s.pop("payload_json")
    out = dict(o)
    out["routing"], out["final"] = _load(out.pop("routing_json")), _load(out.pop("final_json"))
    return {"orchestration": out, "runs": runs, "steps": steps}


def list_orchestrations(conn, limit: int = 30) -> list[dict]:
    rows = conn.execute(
        """SELECT o.event_id, o.orchestration_id, o.status, o.started_at, o.finished_at, o.duration_ms,
                  e.event_type, e.severity, r.priority_score,
                  (SELECT GROUP_CONCAT(agent, ',') FROM agent_runs a WHERE a.orchestration_id = o.orchestration_id) AS agents
           FROM orchestrations o JOIN events e ON e.event_id = o.event_id
           LEFT JOIN enriched_requests r ON r.event_id = o.event_id
           ORDER BY o.started_at DESC LIMIT ?""", (limit,)).fetchall()
    return [dict(r) for r in rows]


if __name__ == "__main__":
    c = db.connect()
    if len(sys.argv) > 1:
        d = get_orchestration(c, sys.argv[1])
        if d is None:
            print("no orchestration for", sys.argv[1]); sys.exit(1)
        o = d["orchestration"]
        print(f"{o['event_id']}  status={o['status']}  {o['duration_ms']} ms")
        print("routing:", json.dumps(d["routing"], indent=1))
        for s in d["steps"]:
            who = next((r["agent"] for r in d["runs"] if r["run_id"] == s["run_id"]), "-")
            print(f"{s['ts']}  {who:<11} {s['kind']:<9} {s['name'] or '':<28} {s['duration_ms'] or ''}")
        print("final:", json.dumps(d["final"], indent=1))
    else:
        print("jobs:", job_counts(c))
        for r in list_orchestrations(c, 10):
            print(f"{r['event_id']:<12} {r['status']:<10} {r['event_type']:<15} score={r['priority_score']}  agents={r['agents']}")