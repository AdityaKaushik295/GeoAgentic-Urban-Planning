"""
End-to-end consistency: producer -> consumer -> database -> API, asserting that traces, metrics, the agent queue,
orchestrations and API output all agree.

  python -m tests.test_end_to_end           offline: in-memory replay of the real producer through the real consumer
                                            (features/priority from the Phase 2 results), agents stubbed with a
                                            rules-style worker; no Kafka, no Gemini
  python -m tests.test_end_to_end --live    against the running stack (scripts/start_stack.sh): sends events with the
                                            real producer and checks the API, including Kafka lag. Wipes the database.
"""
import argparse
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from fastapi.testclient import TestClient

from backend.api.app import create_app
from backend.database import agent_store, db
from scripts.seed_demo_db import seed


def check_consistency(client, conn, expect_agents=True):
    m = client.get("/api/stream/metrics").json()
    n_events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    n_rej = conn.execute("SELECT COUNT(*) FROM rejected_events").fetchone()[0]
    assert m["processed"] == n_events and m["rejected"] + m["failures"] == n_rej
    assert m["consumed"] == n_events + n_rej
    # every stored event has a complete trace in pipeline order
    stored = {r[0]: r[1] for r in conn.execute("SELECT trace_key, COUNT(*) FROM event_trace WHERE stage='STORED' GROUP BY 1")}
    assert len(stored) == n_events, (len(stored), n_events)
    sample = [r[0] for r in conn.execute("SELECT event_id FROM events ORDER BY RANDOM() LIMIT 15")]
    for eid in sample:
        stages = [s["stage"] for s in client.get(f"/api/stream/events/{eid}/trace").json()["stages"]]
        assert stages[:1] == ["PRODUCED"] and "CONSUMED" in stages and "STORED" in stages, (eid, stages)
        ts = [s["ts"] for s in client.get(f"/api/stream/events/{eid}/trace").json()["stages"]]
        assert ts == sorted(ts), eid
    # every High, open request is in the agent queue (and nothing else is)
    should_queue = conn.execute("SELECT COUNT(*) FROM enriched_requests WHERE priority_category='High' AND is_active=1").fetchone()[0]
    jobs = sum(agent_store.job_counts(conn).values())
    assert jobs == should_queue, (jobs, should_queue)
    # API summary equals SQL
    s = client.get("/api/ops/summary").json()
    assert s["total"] == n_events and s["by_priority"].get("High", 0) == conn.execute(
        "SELECT COUNT(*) FROM enriched_requests WHERE priority_category='High'").fetchone()[0]
    assert len(client.get("/api/ops/high-priority?limit=200").json()["requests"]) == s["by_priority"].get("High", 0)
    # orchestrations match their jobs
    orchs = client.get("/api/agents/orchestrations?limit=200").json()
    done = agent_store.job_counts(conn)["done"]
    assert len(orchs["orchestrations"]) >= done
    for o in orchs["orchestrations"][:5]:
        d = client.get(f"/api/agents/orchestrations/{o['event_id']}").json()
        assert d["orchestration"]["routing"] is not None and d["runs"]
    return m, s


def offline():
    path = Path(tempfile.mkdtemp()) / "e2e.db"
    conn = db.connect(path)
    seed(conn, 300, log=lambda *_: None)
    client = TestClient(create_app(path, reader_factory=None, sample_interval_s=None))
    m, s = check_consistency(client, conn)
    print(f"OK  {m['processed']} stored / {m['rejected']} rejected; traces, API summary and agent queue "
          f"({agent_store.job_counts(conn)['queued']} High-priority open requests) agree with the database")
    # run the real worker loop with a stub service so orchestration -> API consistency is exercised
    from backend.services.agent_worker import run_worker

    class StubService:
        def run_event(self, event_id):
            c = db.connect(path)
            oid = f"ORCH_{event_id}"
            agent_store.start_orchestration(c, oid, event_id, {"selected": [{"agent": "road", "reason": "stub"}], "skipped": []})
            agent_store.start_run(c, f"{oid}:road", oid, event_id, "road", "specialist", {})
            agent_store.finish_run(c, f"{oid}:road", "completed", "rules", None, {"finding": "stub"})
            agent_store.finish_orchestration(c, oid, "completed", final={"recommendation": {"decision": "escalate"}})
            db.add_trace(c, event_id, "AGENTS_COMPLETE", db.now_iso(), "decision: escalate"); c.commit(); c.close()
            return {"seconds": 0, "agents": ["road"], "reasoning": {"road": "rules"}, "final": {"recommendation": {"decision": "escalate"}}}

    run_worker(StubService(), conn, max_jobs=5, poll_s=0, log=lambda *_: None)
    check_consistency(client, conn)
    assert client.get("/api/agents/orchestrations").json()["jobs"]["done"] == 5
    print("OK  worker processed 5 queued jobs; orchestrations, job counts and API output agree")
    print("\nEnd-to-end (offline) checks passed.")


def live_run(base="http://127.0.0.1:8000", limit=200, rate=50):
    import json
    import urllib.request
    get = lambda p: json.load(urllib.request.urlopen(base + p, timeout=15))
    post = lambda p: json.load(urllib.request.urlopen(urllib.request.Request(base + p, method="POST"), timeout=15))
    assert get("/api/health")["kafka_reachable"], "Kafka not reachable: start the stack first"
    conn = db.connect()
    db.reset(conn)
    subprocess.run([sys.executable, "-m", "backend.streaming.producer", "--rate", str(rate), "--limit", str(limit), "--bad-every", "25"], check=True)
    deadline = time.time() + 120
    while time.time() < deadline and (get("/api/stream/metrics")["lag"] or 0) > 0:
        time.sleep(1)
    m = get("/api/stream/metrics")
    assert m["lag"] == 0, m["lag"]
    expected_bad = limit // 25
    print(f"produced {m['produced']} consumed {m['consumed']} processed {m['processed']} rejected {m['rejected']} (expected ~{expected_bad}) lag {m['lag']}")
    assert m["processed"] == limit and m["rejected"] >= expected_bad - 1
    # pause / resume: lag must grow while paused and drain after
    post("/api/stream/consumer/pause"); time.sleep(3)
    subprocess.run([sys.executable, "-m", "backend.streaming.producer", "--rate", "100", "--limit", "60"], check=True)
    time.sleep(2)
    paused = get("/api/stream/metrics")
    assert paused["lag"] > 0 and paused["components"]["consumer"]["state"] == "paused", paused["lag"]
    post("/api/stream/consumer/resume")
    deadline = time.time() + 60
    while time.time() < deadline and get("/api/stream/metrics")["lag"] > 0:
        time.sleep(1)
    assert get("/api/stream/metrics")["lag"] == 0
    print("OK  live: stream counts reconcile, lag grew while paused and drained after resume")
    print("\nEnd-to-end (live) checks passed.")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    a = ap.parse_args()
    live_run(a.base) if a.live else offline()
