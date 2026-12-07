"""
Tests the backend API on a temporary database filled by the real consumer loop (no Kafka, no Gemini).
Run from the project root:   python -m tests.test_api
"""
import contextlib
import io
import json
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from backend.api.app import create_app, live_changes
from backend.database import agent_store, db
from backend.services import analytics
from backend.streaming import consumer as cons
from tests.test_consumer_pipeline import FakeConsumer, make_stream, quiet


class FakeReader:
    """Stands in for the Kafka offsets reader."""
    def __init__(self, lag=7):
        self.lag = lag
    def partitions_for_topic(self, topic): return {0}
    def beginning_offsets(self, tps): return {tp: 0 for tp in tps}
    def end_offsets(self, tps): return {tp: 100 for tp in tps}
    def committed(self, tp): return 100 - self.lag
    def close(self, autocommit=False): pass


def main():
    path = Path(tempfile.mkdtemp()) / "api.db"
    conn = db.connect(path)
    enrich_calls = []

    def enrich(event):
        if event["event_category"] != "REQUEST":
            return {"stages": {}}
        sev = event["severity"]
        feats = {"priority_score": 40 + sev * 6, "priority_category": "High" if sev >= 6 else "Low", "is_active": 1,
                 "severity_score": sev * 10, "domain_stress_score": 50, "facility_impact_score": 40,
                 "complaint_density_score": 30, "domain": "road"}
        enrich_calls.append(event["event_id"])
        return {"stages": {"ENRICHED": db.now_iso(), "PRIORITISED": db.now_iso()}, "enriched": feats}

    with contextlib.redirect_stdout(io.StringIO()):
        stats = cons.run(FakeConsumer(make_stream(80, 10)), conn, lambda m: None, enrich=enrich,
                         idle_timeout=0, poll_ms=0, log=quiet)
    stored, rejected = stats["stored"], stats["rejected"]
    # one agent orchestration so the agent endpoints have data
    high = conn.execute("SELECT event_id FROM enriched_requests WHERE priority_category='High' LIMIT 1").fetchone()[0]
    agent_store.start_orchestration(conn, f"ORCH_{high}", high, {"selected": [{"agent": "road", "reason": "test"}], "skipped": []})
    agent_store.start_run(conn, f"ORCH_{high}:road", f"ORCH_{high}", high, "road", "specialist", {})
    agent_store.finish_run(conn, f"ORCH_{high}:road", "completed", "rules", None, {"x": 1})
    agent_store.add_step(conn, f"ORCH_{high}", f"ORCH_{high}:road", "tool_call", "get_request_details", {"ok": True}, 1.2)
    agent_store.finish_orchestration(conn, f"ORCH_{high}", "completed", final={"recommendation": {"decision": "escalate"}})
    conn.commit()

    client = TestClient(create_app(path, reader_factory=lambda: FakeReader(7), sample_interval_s=None))

    # ---- health / metrics
    h = client.get("/api/health").json()
    assert h["kafka_reachable"] and h["components"]["consumer"]["state"] == "stopped", h
    assert h["components"]["producer"]["state"] == "not_started"          # no producer ran: reported honestly
    m = client.get("/api/stream/metrics").json()
    assert m["processed"] == stored and m["rejected"] == rejected and m["consumed"] == stored + rejected, m
    assert m["lag"] == 7 and m["dlq_size"] == 100 and m["produced"] is None, m
    assert m["latency_ms"]["samples"] == stored and m["latency_ms"]["max"] >= m["latency_ms"]["p95"] >= 0, m["latency_ms"]
    assert m["throughput_eps"]["last_10s"] == round(stored / 10, 2)       # everything was stored just now
    print(f"OK  health and metrics agree with the database (stored {stored}, rejected {rejected}, lag 7 from the broker)")

    # ---- Kafka down => unavailable, never invented
    down = TestClient(create_app(path, reader_factory=lambda: (_ for _ in ()).throw(RuntimeError("NoBrokersAvailable")),
                                 sample_interval_s=None))
    md = down.get("/api/stream/metrics").json()
    assert md["kafka"]["available"] is False and md["lag"] is None and md["dlq_size"] is None, md
    assert md["processed"] == stored                                     # database numbers still there
    print("OK  with Kafka unreachable, lag and DLQ size are null and say why; database metrics still served")
    nokafka = TestClient(create_app(path, reader_factory=None, sample_interval_s=None))
    assert nokafka.get("/api/stream/metrics").json()["lag"] is None

    # ---- events and trace
    ev = client.get("/api/stream/events?limit=500").json()["events"]
    assert len(ev) == stored + rejected and {e["status"] for e in ev} == {"stored", "validation_error"}
    first = next(e for e in ev if e["status"] == "stored")
    tr = client.get(f"/api/stream/events/{first['id']}/trace").json()
    stages = [s["stage"] for s in tr["stages"]]
    assert stages[0] == "PRODUCED" and stages[-1] in ("STORED", "AGENTS_QUEUED"), stages
    assert all(s["since_previous_ms"] is not None for s in tr["stages"])
    assert client.get("/api/stream/events/NOPE/trace").status_code == 404
    print("OK  events list (stored + rejected) and per-event trace with stage durations")

    # ---- pause / resume flags
    assert client.post("/api/stream/consumer/pause").json() == {"consumer_paused": True}
    assert db.get_flag(conn, "consumer_paused") == "1"
    assert client.get("/api/stream/metrics").json()["consumer_paused"] is True
    client.post("/api/stream/consumer/resume")
    assert db.get_flag(conn, "consumer_paused") == "0"
    client.post("/api/agents/worker/pause")
    assert db.get_flag(conn, "agent_worker_paused") == "1"
    client.post("/api/agents/worker/resume")
    assert db.get_flag(conn, "agent_worker_paused") == "0"
    print("OK  pause/resume endpoints write the control flags the workers read")

    # ---- lag history
    analytics.record_lag_sample(conn, 12)
    analytics.record_lag_sample(conn, 3, ts="2999-01-01T00:00:00.000+00:00")
    hist = client.get("/api/stream/lag-history").json()["samples"]
    assert [s["lag"] for s in hist][-2:] == [12, 3]
    print("OK  lag history recorded and returned in time order")

    # ---- ops
    s = client.get("/api/ops/summary").json()
    assert s["total"] == stored and sum(s["by_type"].values()) == stored
    assert s["high_severity"]["count"] == conn.execute("SELECT COUNT(*) FROM events WHERE severity >= 8").fetchone()[0]
    assert sum(c["requests"] + c["sensors"] for c in s["geo_grid"]) == stored
    assert sum(b["count"] for b in s["events_over_time"]["series"]) == stored
    assert sum(s["by_priority"].values()) == len(enrich_calls)
    hp = client.get("/api/ops/high-priority").json()["requests"]
    assert hp and hp == sorted(hp, key=lambda r: -r["priority_score"]) and hp[0]["priority_category"] == "High"
    print("OK  ops summary: counts by type, high severity, events over time, geographic grid all reconcile with the database")

    g = client.get("/api/ops/map").json()
    layers = {f["properties"]["layer"] for f in g["features"]}
    assert {"request", "sensor"} <= layers and "synthetic" in g["note"]
    assert all(f["properties"]["data_source"] == "synthetic" for f in g["features"] if f["properties"]["layer"] != "tank" or "data_source" in f["properties"])
    assert not any(f["properties"]["layer"] == "sensor" for f in client.get("/api/ops/map?sensors=false").json()["features"])
    d = client.get(f"/api/ops/requests/{high}").json()
    assert abs(sum(b["weight"] for b in d["priority_breakdown"]) - 1) < 1e-9 and d["agent"]["orchestration"]["status"] == "completed"
    assert client.get("/api/ops/requests/NOPE").status_code == 404
    print("OK  map GeoJSON (synthetic labelled), request detail with priority breakdown and agent result")

    # ---- agents
    o = client.get("/api/agents/orchestrations").json()
    assert len(o["orchestrations"]) == 1 and o["orchestrations"][0]["agents"] == ["road"] and o["reasoning_mix"] == {"rules": 1}
    od = client.get(f"/api/agents/orchestrations/{high}").json()
    assert od["orchestration"]["routing"]["selected"][0]["agent"] == "road" and od["steps"][0]["kind"] == "tool_call"
    assert client.get("/api/agents/orchestrations/NOPE").status_code == 404
    print("OK  agent endpoints: list, reasoning mix, full orchestration detail")

    # ---- live updates
    cur = {"events": 0, "orch": "", "comp": None}
    kinds = [k for k, _ in live_changes(conn, cur)]
    assert kinds == ["events", "components", "orchestrations"], kinds
    assert live_changes(conn, cur) == []                                  # nothing new, nothing sent
    db.set_component_status(conn, "producer", "running", {"sent": 5})
    assert [k for k, _ in live_changes(conn, cur)] == ["components"]
    body = client.get("/api/live?request_once=true").text
    assert "event: events" in body and "event: components" in body and body.count("data:") >= 3
    payload = json.loads(next(l for l in body.splitlines() if l.startswith("data:"))[5:])
    assert payload["events"]
    print("OK  live SSE stream sends events, component changes and orchestration updates, only once each")

    print("\nAll API checks passed.")


if __name__ == "__main__":
    main()
