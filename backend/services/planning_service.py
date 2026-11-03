"""
Agent orchestration for one event:

  router  ->  the selected specialist agents run IN PARALLEL (each calls its tools, then reasons)
          ->  each finished finding is handed to the Planning Coordinator
          ->  the coordinator combines them into the final recommendation

Everything is recorded in SQLite as it happens: the routing decision (with the agents skipped and why),
one run per agent, and every tool call, Gemini call, handoff and error as a timestamped step.
"""
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from backend.agents.base import RunLog
from backend.agents.coordinator import PlanningCoordinator
from backend.agents.road_agent import RoadAgent
from backend.agents.router import route, specialists
from backend.agents.traffic_agent import TrafficAgent
from backend.agents.water_agent import WaterAgent
from backend.database import agent_store, db
from backend.tools.infrastructure_tools import ToolBox

AGENTS = {a.name: a for a in (RoadAgent(), WaterAgent(), TrafficAgent())}


def event_summary(row: dict) -> dict:
    keys = ("event_id", "event_type", "severity", "status", "data_source", "priority_score", "priority_category")
    return {k: row[k] for k in keys}


class PlanningService:
    def __init__(self, ctx, conn_factory, llm=None, max_workers: int = 3):
        self.ctx, self.conn_factory, self.llm, self.max_workers = ctx, conn_factory, llm, max_workers
        self.coordinator = PlanningCoordinator()

    # ------------------------------------------------------------------ one specialist (runs in its own thread)
    def _run_specialist(self, name: str, orch_id: str, event_id: str, event: dict):
        conn = self.conn_factory()
        agent, run_id = AGENTS[name], f"{orch_id}:{name}"
        try:
            toolbox = ToolBox(self.ctx, conn, event_id)
            agent_store.start_run(conn, run_id, orch_id, event_id, name, "specialist",
                                  {"responsibility": agent.responsibility, "tools": [t for t, _ in agent.plan(event)]})
            runlog = RunLog(conn, orch_id, run_id)
            try:
                result = agent.run(toolbox, runlog, self.llm, event)
            except Exception as exc:                                  # a bug in a tool must not stop the other agents
                message = f"{type(exc).__name__}: {exc}"
                runlog.step("error", "agent_failed", {"error": message})
                agent_store.finish_run(conn, run_id, "failed", error=message)
                return name, None
            agent_store.finish_run(conn, run_id, "completed", result["reasoning"], result["model"],
                                   result["finding"], result["llm_calls"], result["error"])
            return name, result
        finally:
            conn.close()

    # ------------------------------------------------------------------ the whole orchestration
    def run_event(self, event_id: str) -> dict:
        conn = self.conn_factory()
        started = time.perf_counter()
        try:
            self.ctx.load_live(conn)                                  # pick up sensor readings and requests that arrived since startup
            agent_store.delete_orchestration(conn, event_id)          # a retry starts clean
            row = ToolBox(self.ctx, conn, event_id).row
            event = event_summary(row)
            routing = route(row)
            orch_id = f"ORCH_{event_id}"
            agent_store.start_orchestration(conn, orch_id, event_id, routing)
            orch_log = RunLog(conn, orch_id, None)
            orch_log.step("routing", "router", routing)
            db.add_trace(conn, event_id, "AGENTS_STARTED", db.now_iso(),
                         "agents: " + ", ".join(specialists(routing)))
            conn.commit()

            chosen = specialists(routing)
            with ThreadPoolExecutor(max_workers=min(self.max_workers, len(chosen))) as pool:
                futures = [pool.submit(self._run_specialist, n, orch_id, event_id, event) for n in chosen]
                results = dict(f.result() for f in futures)

            findings = {}
            for name in chosen:                                       # hand each finished finding to the coordinator
                if results[name] is not None:
                    findings[name] = results[name]["finding"]
                    orch_log.step("handoff", f"{name} -> coordinator", {"finding": results[name]["finding"]})
            if not findings:
                agent_store.finish_orchestration(conn, orch_id, "failed", error="every specialist agent failed")
                raise RuntimeError("every specialist agent failed")

            run_id = f"{orch_id}:coordinator"
            agent_store.start_run(conn, run_id, orch_id, event_id, "coordinator", "coordinator",
                                  {"findings_received_from": sorted(findings), "routing": routing})
            runlog = RunLog(conn, orch_id, run_id)
            try:
                out = self.coordinator.run(runlog, self.llm, event, routing, findings)
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                runlog.step("error", "coordinator_failed", {"error": message})
                agent_store.finish_run(conn, run_id, "failed", error=message)
                agent_store.finish_orchestration(conn, orch_id, "failed", error=message)
                raise
            agent_store.finish_run(conn, run_id, "completed", out["reasoning"], out["model"], out["plan"],
                                   out["llm_calls"], out["error"])

            reasoning = {n: r["reasoning"] for n, r in results.items() if r is not None}
            reasoning["coordinator"] = out["reasoning"]
            final = {"event_id": event_id, "event_type": event["event_type"], "recommendation": out["plan"],
                     "agents_ran": sorted(findings), "failed_agents": [n for n in chosen if results[n] is None],
                     "reasoning": reasoning, "synthetic_data": event["data_source"] == "synthetic",
                     "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            agent_store.finish_orchestration(conn, orch_id, "completed", final=final)
            db.add_trace(conn, event_id, "AGENTS_COMPLETE", db.now_iso(), f"decision: {out['plan']['decision']}")
            conn.commit()
            return {"event_id": event_id, "agents": sorted(findings), "reasoning": reasoning, "final": final,
                    "seconds": round(time.perf_counter() - started, 2)}
        finally:
            conn.close()