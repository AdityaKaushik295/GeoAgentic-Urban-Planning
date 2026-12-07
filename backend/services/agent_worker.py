"""
Agent worker: takes High-priority requests queued by the consumer (highest score first) and runs the agent
orchestration on each. Writes a heartbeat ("agent_worker") like the other components.

Usage (from the project root):
    python -m backend.services.agent_worker                    # run until Ctrl+C
    python -m backend.services.agent_worker --max-jobs 3       # stop after 3 events
    python -m backend.services.agent_worker --rules            # never call Gemini (agents say "rules")
"""
import argparse
import os
import time

from backend.agents.llm import make_client
from backend.config import AGENT_MODE, HEARTBEAT_INTERVAL_S
from backend.database import agent_store, db

MAX_ATTEMPTS = 2


def run_worker(service, conn, max_jobs=None, idle_timeout=None, poll_s=1.0, log=print, clock=time.monotonic,
               sleep=time.sleep, llm_description="") -> dict:
    stats = {"done": 0, "failed": 0}
    last = {"event_id": None, "error": None}
    started_at, last_beat, last_work = db.now_iso(), -1e9, clock()
    recovered = agent_store.requeue_running(conn)
    if recovered:
        log(f"Recovered {recovered} job(s) interrupted by an earlier crash.")

    def beat(state, force=False):
        nonlocal last_beat
        if not force and clock() - last_beat < HEARTBEAT_INTERVAL_S:
            return
        last_beat = clock()
        db.set_component_status(conn, "agent_worker", state, {
            **agent_store.job_counts(conn), "processed": stats["done"], "failed_jobs": stats["failed"],
            "last_event_id": last["event_id"], "last_error": last["error"], "mode": llm_description,
            "started_at": started_at, "pid": os.getpid()})

    log(f"Agent worker started. Reasoning: {llm_description}")
    final = "stopped"
    try:
        while True:
            if db.get_flag(conn, "agent_worker_paused") == "1":      # set from the dashboard
                beat("paused")
                sleep(poll_s)
                continue
            job = agent_store.claim_next_job(conn)
            if job is None:
                beat("idle")
                if idle_timeout is not None and clock() - last_work >= idle_timeout:
                    log(f"No queued jobs for {idle_timeout}s, stopping.")
                    break
                sleep(poll_s)
                continue
            last_work, last["event_id"] = clock(), job["event_id"]
            beat("running", force=True)
            log(f"-> {job['event_id']} (priority {job['priority_score']}, attempt {job['attempts']})")
            try:
                result = service.run_event(job["event_id"])
                agent_store.finish_job(conn, job["event_id"], "done")
                stats["done"] += 1
                log(f"   done in {result['seconds']}s: agents {result['agents']}, reasoning {result['reasoning']}, "
                    f"decision {result['final']['recommendation']['decision']}")
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                last["error"] = message
                if job["attempts"] < MAX_ATTEMPTS:
                    conn.execute("UPDATE agent_jobs SET status='queued', error=? WHERE event_id=?", (message, job["event_id"]))
                    conn.commit()
                else:
                    agent_store.finish_job(conn, job["event_id"], "failed", message)
                    stats["failed"] += 1
                log(f"   FAILED: {message}")
            if max_jobs and stats["done"] + stats["failed"] >= max_jobs:
                log(f"Reached --max-jobs {max_jobs}, stopping.")
                break
    except KeyboardInterrupt:
        log("\nStopped by user.")
    except Exception as exc:
        last["error"], final = f"{type(exc).__name__}: {exc}", "error"
        raise
    finally:
        beat(final, force=True)
    log(f"Done. completed {stats['done']} | failed {stats['failed']}")
    return stats


def main():
    ap = argparse.ArgumentParser(description="Run the agents on queued High-priority requests.")
    ap.add_argument("--max-jobs", type=int, default=None)
    ap.add_argument("--idle-timeout", type=float, default=None, help="stop after N seconds with an empty queue")
    ap.add_argument("--rules", action="store_true", help="do not call Gemini; agents use their rule-based logic")
    args = ap.parse_args()

    from backend.services.enrichment import build_enricher
    from backend.services.planning_service import PlanningService

    conn = db.connect()
    enricher = build_enricher(conn)                       # same spatial context the consumer uses
    llm, description = make_client("rules" if args.rules else AGENT_MODE)
    print(f"Reasoning mode: {description}")
    service = PlanningService(enricher.ctx, db.connect, llm)
    try:
        run_worker(service, conn, args.max_jobs, args.idle_timeout, llm_description=description)
    finally:
        conn.close()


if __name__ == "__main__":
    main()