"""
Tests the agent layer WITHOUT calling Gemini (a scripted fake stands in for it):
  jobs and routing, tools, the Gemini HTTP client, orchestration and logging, fallbacks, failures, the worker.
Run from the project root:   python -m tests.test_agents
"""
import json
import tempfile
import threading
import time
from collections import Counter, namedtuple
from pathlib import Path

from kafka import TopicPartition

from backend.agents import router
from backend.agents.base import validate_finding
from backend.agents.llm import GeminiClient, LLMBadOutput, LLMUnavailable, RateLimiter
from backend.database import agent_store, db
from backend.services.agent_worker import run_worker
from backend.services.enrichment import Enricher, load_config
from backend.services.planning_service import PlanningService
from backend.streaming import consumer as cons
from backend.streaming import producer as prod
from backend.tools.infrastructure_tools import ToolBox
from backend.tools.spatial_tools import SpatialContext

Record = namedtuple("Record", "partition offset value timestamp")
TP = TopicPartition("urban.events", 0)
quiet = lambda *_: None


class FakeConsumer:
    def __init__(self, records):
        self.queue = [records[i:i + 100] for i in range(0, len(records), 100)]
    def assignment(self): return {TP}
    def paused(self): return set()
    def pause(self, *a): pass
    def resume(self, *a): pass
    def poll(self, timeout_ms=0, max_records=None): return {TP: self.queue.pop(0)} if self.queue else {}
    def commit(self): pass


class FakeLLM:
    """Behaves like a well-behaved Gemini: valid JSON that only cites tools that ran and agents that took part."""
    model = "fake-gemini"

    def __init__(self, delay=0.0, fail_for=(), bad_finding_for=(), bad_plan=False, unavailable=False):
        self.delay, self.fail_for, self.bad_finding_for = delay, set(fail_for), set(bad_finding_for)
        self.bad_plan, self.unavailable, self.calls, self._lock = bad_plan, unavailable, [], threading.Lock()

    def generate_json(self, system, prompt):
        time.sleep(self.delay)
        who = next(a for a in ("Road Agent", "Water Agent", "Traffic Agent", "Planning Coordinator") if a in system)
        with self._lock:
            self.calls.append(who)
        if self.unavailable or who in self.fail_for:
            raise LLMUnavailable("quota exhausted (HTTP 429): test")
        meta = {"model": self.model, "latency_ms": 5, "prompt_tokens": 100, "output_tokens": 50, "total_tokens": 150}
        if who == "Planning Coordinator":
            ran = json.loads(prompt.split("AGENTS THAT RAN (use only these as owners): ")[1].split("\n")[0].replace("'", '"'))
            owner = "ghost" if self.bad_plan else ran[0]
            return {"decision": "proceed_with_conditions", "summary": "Fake summary.", "priority": "high",
                    "action_plan": [{"action": f"act {a}", "owner": owner if i == 0 else a, "timeframe": "within_week"} for i, a in enumerate(ran)],
                    "conflicts_and_dependencies": [{"between": ran, "issue": "x", "resolution": "y"}],
                    "supporting_findings": [{"agent": a, "used": "its finding"} for a in ran], "rationale": "Because."}, meta
        allowed = json.loads(prompt.split("allowed source_tool values: ")[1].split("):")[0].replace("'", '"'))
        tool = "get_not_run" if who in self.bad_finding_for else allowed[0]
        return {"issue": f"{who} issue", "assessment": "high", "evidence": [{"fact": "a fact", "source_tool": tool}],
                "proposed_intervention": f"{who} action", "timeframe": "within_week", "dependencies": []}, meta


def build_database():
    """Stream all 3000 events through the real consumer + enrichment into a temporary database."""
    cfg = load_config()
    ctx = SpatialContext.load()
    path = Path(tempfile.mkdtemp()) / "agents.db"
    conn = db.connect(path)
    rows = prod.build_event_rows()
    stream = [Record(0, i, prod.encode(prod.stamp(r)), int(time.time() * 1000)) for i, r in enumerate(rows)]
    cons.run(FakeConsumer(stream), conn, lambda m: None, enrich=Enricher(ctx, cfg), idle_timeout=0, poll_ms=0, log=quiet)
    return ctx, cfg, path, conn, stream


def main():
    t0 = time.perf_counter()
    ctx, cfg, path, conn, stream = build_database()
    factory = lambda: db.connect(path)
    print(f"built a database from the full stream in {time.perf_counter() - t0:.1f}s")

    # ---- 1. jobs: only High-priority, still-open requests are queued --------------------------------------------
    expected = conn.execute("SELECT COUNT(*) FROM enriched_requests WHERE priority_category='High' AND is_active=1").fetchone()[0]
    counts = agent_store.job_counts(conn)
    assert counts["queued"] == expected > 0 and sum(counts.values()) == expected, (counts, expected)
    bad = conn.execute("""SELECT COUNT(*) FROM agent_jobs j JOIN enriched_requests r ON r.event_id=j.event_id
                          WHERE r.priority_category != 'High' OR r.is_active = 0""").fetchone()[0]
    assert bad == 0
    assert conn.execute("SELECT COUNT(*) FROM event_trace WHERE stage='AGENTS_QUEUED'").fetchone()[0] == expected
    before = conn.execute("SELECT COUNT(*) FROM agent_jobs").fetchone()[0]
    cons.run(FakeConsumer(stream), conn, lambda m: None, idle_timeout=0, poll_ms=0, log=quiet)
    assert conn.execute("SELECT COUNT(*) FROM agent_jobs").fetchone()[0] == before
    print(f"OK  {expected} High-priority open requests queued for the agents (of 1000); replays queue nothing new")

    # ---- 2. routing ------------------------------------------------------------------------------------------------
    combos = Counter()
    for r in conn.execute("SELECT j.event_id FROM agent_jobs j"):
        tb_row = ToolBox(ctx, conn, r["event_id"]).row
        routing = router.route(tb_row)
        names = [s["agent"] for s in routing["selected"]]
        assert names[-1] == "coordinator" and len(names) >= 2, names
        assert {s["agent"] for s in routing["selected"]}.isdisjoint({s["agent"] for s in routing["skipped"]})
        assert all(s["reason"] for s in routing["selected"] + routing["skipped"])
        etype = tb_row["event_type"]
        if etype in router.ROAD_EVENTS:
            assert "road" in names
            tank_dep = tb_row["nearest_tank_m"] <= 1000 and tb_row["nearest_tank_stress_score"] >= 60
            assert ("water" in names) == tank_dep
            assert ("traffic" in names) == (tb_row["traffic_count"] > 0)
        elif etype == "PIPELINE_LEAK":
            assert "water" in names
        else:
            assert names == ["water", "coordinator"], (etype, names)
        combos[(etype, tuple(names[:-1]))] += 1
    assert len({c[1] for c in combos}) >= 3, "routing should vary between events"
    print("OK  routing follows the rules for every queued event; agents are not called for every event:")
    for (etype, agents), n in sorted(combos.items()):
        print(f"      {etype:<15} -> {'+'.join(agents):<20} x{n}")

    # ---- 3. tools -------------------------------------------------------------------------------------------------
    eid = conn.execute("SELECT j.event_id FROM agent_jobs j JOIN events e ON e.event_id=j.event_id "
                       "WHERE e.event_type='ROAD_DAMAGE' ORDER BY j.priority_score DESC LIMIT 1").fetchone()[0]
    tb = ToolBox(ctx, conn, eid)
    d = tb.get_request_details()
    stored = conn.execute("SELECT priority_score, nearest_tank_id FROM enriched_requests WHERE event_id=?", (eid,)).fetchone()
    assert d["priority"]["score"] == stored["priority_score"] and d["data_source"] == "synthetic"
    roads = tb.get_road_network_context(500)
    assert roads["segments_within"] == sum(roads["by_class"].values()) > 0
    nearby = tb.get_nearby_requests(500)
    assert eid not in [n["event_id"] for n in nearby["nearest"]]
    assert nearby["nearest"] == sorted(nearby["nearest"], key=lambda n: n["distance_m"])
    traffic = tb.get_traffic_readings(500)
    mean, n = ctx.sensor_stats("TRAFFIC", tb.x, tb.y, 500)
    assert traffic["count"] == n and (mean is None or abs(traffic["mean"] - mean) < 0.06)
    tanks = tb.get_nearby_tanks(1500)["tanks"]
    assert tanks == sorted(tanks, key=lambda t: t["distance_m"])
    fac = tb.get_nearby_facilities(1000)
    assert all(f["distance_m"] <= 1000 for f in fac["nearest"])
    assert set(tb.get_water_sensor_readings(500)) == {"radius_m", "note", "pressure", "level"}
    print("OK  tools return real, consistent data (priority matches the database, counts match the spatial context)")

    # ---- 4. Gemini HTTP client (fake transport) -----------------------------------------------------------------------
    sent = []
    def ok(url, headers, body, timeout):
        sent.append((url, headers, json.loads(body)))
        text = '```json\n{"ok": true}\n```'
        return 200, json.dumps({"candidates": [{"content": {"parts": [{"text": "hidden", "thought": True}, {"text": text}]},
                                                "finishReason": "STOP"}],
                                "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 3, "totalTokenCount": 15}})
    c = GeminiClient("KEY", "gemini-test", rpm=0, transport=ok)
    obj, meta = c.generate_json("sys", "prompt")
    url, headers, body = sent[0]
    assert obj == {"ok": True} and meta["total_tokens"] == 15 and meta["model"] == "gemini-test"
    assert url.endswith("/models/gemini-test:generateContent") and headers["x-goog-api-key"] == "KEY"
    assert body["systemInstruction"]["parts"][0]["text"] == "sys" and body["contents"][0]["parts"][0]["text"] == "prompt"
    assert body["generationConfig"]["responseMimeType"] == "application/json"

    responses = iter([(429, json.dumps({"error": {"message": "slow down", "details": [{"retryDelay": "7s"}]}})), (200, ok(0, 0, b"{}", 0)[1])])
    slept = []
    c = GeminiClient("KEY", rpm=0, transport=lambda *a: next(responses), sleep=slept.append)
    assert c.generate_json("s", "p")[0] == {"ok": True} and slept and 7 <= slept[0] <= 9
    c = GeminiClient("KEY", rpm=0, transport=lambda *a: (429, json.dumps({"error": {"message": "daily quota"}})), sleep=slept.append)
    for _ in range(2):
        try: c.generate_json("s", "p"); raise AssertionError("expected quota error")
        except LLMUnavailable: pass
    assert c.calls == 1, "after a quota error the client must not keep calling the API"
    c = GeminiClient("KEY", rpm=0, transport=lambda *a: (400, json.dumps({"error": {"message": "API key not valid"}})))
    try: c.generate_json("s", "p"); raise AssertionError
    except LLMUnavailable as exc: assert "API key not valid" in str(exc)
    for payload in ({"candidates": []}, {"candidates": [{"content": {"parts": [{"text": "not json"}]}}]}):
        c = GeminiClient("KEY", rpm=0, transport=lambda *a, p=payload: (200, json.dumps(p)))
        try: c.generate_json("s", "p"); raise AssertionError
        except LLMBadOutput: pass
    try: GeminiClient("")
    except LLMUnavailable: pass
    now = [0.0]; waits = []
    rl = RateLimiter(60, clock=lambda: now[0], sleep=lambda s: (waits.append(round(s, 2)), now.__setitem__(0, now[0] + s)))
    for _ in range(3): rl.wait()
    assert waits == [1.0, 1.0], waits
    print("OK  Gemini client: request format, JSON/fence/thought-part parsing, retry on short 429, switch-off on quota error, rate limiter")

    # ---- 5. orchestration with a well-behaved fake Gemini --------------------------------------------------------------
    service = PlanningService(ctx, factory, FakeLLM(delay=0.15))
    multi = conn.execute("""SELECT j.event_id FROM agent_jobs j JOIN events e ON e.event_id=j.event_id
                            WHERE e.event_type='PIPELINE_LEAK' ORDER BY j.priority_score DESC LIMIT 1""").fetchone()
    event_id = multi["event_id"] if multi else eid
    res = service.run_event(event_id)
    d = agent_store.get_orchestration(conn, event_id)
    o, runs, steps = d["orchestration"], d["runs"], d["steps"]
    selected = [s["agent"] for s in o["routing"]["selected"]]
    assert o["status"] == "completed" and sorted(r["agent"] for r in runs) == sorted(selected)
    assert {r["agent"] for r in runs}.isdisjoint({s["agent"] for s in o["routing"]["skipped"]}), "a skipped agent has a run"
    assert steps[0]["kind"] == "routing" and steps[0]["run_id"] is None
    for r in runs:
        mine = [s for s in steps if s["run_id"] == r["run_id"]]
        kinds = [s["kind"] for s in mine]
        assert r["status"] == "completed" and r["reasoning"] == "gemini" and r["llm_calls"] == 1 and r["model"] == "fake-gemini"
        assert kinds.count("llm_call") == 1 and kinds[-1] == "llm_call"
        if r["role"] == "specialist":
            assert kinds.count("tool_call") >= 3 and set(kinds) == {"tool_call", "llm_call"}
            assert [s["name"] for s in mine if s["kind"] == "tool_call"] == r["input"]["tools"]
    assert sum(1 for s in steps if s["kind"] == "handoff") == len(selected) - 1
    assert len(service.llm.calls) == len(selected)                              # specialists + coordinator, nothing more
    rec = o["final"]["recommendation"]
    assert {st["owner"] for st in rec["action_plan"]} <= set(selected)
    specs = [r for r in runs if r["role"] == "specialist"]
    if len(specs) >= 2:
        a, b = sorted(specs, key=lambda r: r["started_at"])[:2]
        assert b["started_at"] < a["finished_at"], "specialists should run in parallel"
    coord = next(r for r in runs if r["role"] == "coordinator")
    assert all(coord["started_at"] >= s["finished_at"] for s in specs), "coordinator starts after the specialists finish"
    stages = [t["stage"] for t in db.get_trace(conn, event_id)]
    assert stages[-2:] == ["AGENTS_STARTED", "AGENTS_COMPLETE"] or ("AGENTS_QUEUED" in stages and "AGENTS_COMPLETE" in stages), stages
    print(f"OK  orchestration of {event_id}: agents {selected}, {len(steps)} logged steps, "
          f"{len(service.llm.calls)} Gemini calls, specialists in parallel, coordinator after them")

    again = service.run_event(event_id)
    assert conn.execute("SELECT COUNT(*) FROM orchestrations WHERE event_id=?", (event_id,)).fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM agent_runs WHERE event_id=?", (event_id,)).fetchone()[0] == len(selected)
    print("OK  running the same event again replaces its orchestration (no duplicate runs)")

    # ---- 6. fallbacks are honest ----------------------------------------------------------------------------------------
    def labels(llm, ev):
        PlanningService(ctx, factory, llm).run_event(ev)
        return {r["agent"]: r["reasoning"] for r in agent_store.get_orchestration(conn, ev)["runs"]}, agent_store.get_orchestration(conn, ev)
    lab, full = labels(FakeLLM(unavailable=True), event_id)
    assert set(lab.values()) == {"rules_fallback"} and full["orchestration"]["status"] == "completed"
    assert any(s["kind"] == "error" and s["name"] == "gemini_failed" for s in full["steps"])
    lab, _ = labels(FakeLLM(bad_finding_for=("Water Agent",)), event_id)
    assert lab["water"] == "rules_fallback" and lab["coordinator"] == "gemini", lab
    lab, _ = labels(FakeLLM(bad_plan=True), event_id)
    assert lab["coordinator"] == "rules_fallback" and all(v == "gemini" for k, v in lab.items() if k != "coordinator"), lab
    lab, full = labels(None, event_id)
    assert set(lab.values()) == {"rules"} and not any(s["kind"] == "llm_call" for s in full["steps"])
    assert all(r["llm_calls"] == 0 and r["model"] is None for r in full["runs"])
    print("OK  Gemini down / invalid finding / invalid plan -> that agent is labelled rules_fallback, the others stay gemini; "
          "no Gemini configured -> labelled rules, zero LLM steps")

    # ---- 7. one failing agent does not stop the rest ----------------------------------------------------------------------
    original = ToolBox.get_road_network_context
    ToolBox.get_road_network_context = lambda self, **k: (_ for _ in ()).throw(RuntimeError("tool bug"))
    try:
        ev = conn.execute("SELECT event_id FROM events WHERE event_type='ROAD_DAMAGE' AND event_id IN (SELECT event_id FROM agent_jobs) LIMIT 1").fetchone()[0]
        PlanningService(ctx, factory, None).run_event(ev)
        d = agent_store.get_orchestration(conn, ev)
        runs = {r["agent"]: r for r in d["runs"]}
        assert runs["road"]["status"] == "failed" and "tool bug" in runs["road"]["error"]
        assert d["orchestration"]["status"] == "failed" or runs["coordinator"]["status"] == "completed"
        assert "road" in d["orchestration"]["final"]["failed_agents"] if d["orchestration"]["final"] else True
    finally:
        ToolBox.get_road_network_context = original
    print("OK  a failing agent is recorded as failed; the other agents and the coordinator still finish")

    # ---- 8. every queued event runs cleanly in rules mode (all routes, all event types) --------------------------------------
    rules_service = PlanningService(ctx, factory, None)
    t = time.perf_counter()
    done = Counter()
    for r in conn.execute("SELECT event_id FROM agent_jobs").fetchall():
        out = rules_service.run_event(r["event_id"])
        done[out["final"]["recommendation"]["decision"]] += 1
    assert sum(done.values()) == expected
    assert conn.execute("SELECT COUNT(*) FROM orchestrations WHERE status != 'completed'").fetchone()[0] == 0
    print(f"OK  all {expected} queued events ran end to end in rules mode in {time.perf_counter() - t:.1f}s; decisions: {dict(done)}")

    # ---- 9. the worker --------------------------------------------------------------------------------------------------------
    conn2 = db.connect(Path(tempfile.mkdtemp()) / "w.db")
    for i, score in enumerate([70, 90, 80]):
        agent_store.enqueue_job(conn2, f"E{i}", score)
    agent_store.claim_next_job(conn2)                        # E1 is 'running' as if the worker crashed
    order = []
    class StubService:
        def run_event(self, eid):
            order.append(eid)
            if eid == "E0": raise RuntimeError("boom")
            return {"seconds": 0.0, "agents": ["road"], "reasoning": {}, "final": {"recommendation": {"decision": "proceed"}}}
    stats = run_worker(StubService(), conn2, idle_timeout=0, poll_s=0, log=quiet, sleep=lambda s: None, llm_description="stub")
    assert order[:2] == ["E1", "E2"] and order.count("E0") == 2, order        # highest score first; crash recovery; 2 attempts
    assert stats == {"done": 2, "failed": 1}, stats
    assert agent_store.job_counts(conn2) == {"queued": 0, "running": 0, "done": 2, "failed": 1}
    hb = db.get_component_status(conn2, "agent_worker")
    assert hb["state"] == "stopped" and hb["detail"]["done"] == 2 and hb["detail"]["mode"] == "stub"
    print("OK  worker: highest priority first, recovers interrupted jobs, retries a failing job once then marks it failed, heartbeat written")
    print("\nAll agent checks passed.")


if __name__ == "__main__":
    main()