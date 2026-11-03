"""
Shared machinery of the agents.

A specialist agent works in three visible phases, each logged as a step the dashboard can show:
  1. TOOLS     it calls its own tools on real data (tool_call steps, with arguments and results)
  2. REASONING one Gemini call turns that evidence into a structured finding (llm_call step)
               - if Gemini is unavailable or answers badly, the agent's rule-based fallback produces the
                 finding instead, and the run is labelled "rules_fallback" (or "rules" when Gemini is not used)
  3. FINDING   the finding is validated: every piece of evidence must cite a tool that really ran
"""
import json
import time

from backend.agents.llm import LLMBadOutput, LLMUnavailable
from backend.database import agent_store

ASSESSMENTS = ("low", "moderate", "high", "critical")
TIMEFRAMES = ("immediate", "within_week", "within_month", "planned")
TIMEFRAME_BY_ASSESSMENT = {"critical": "immediate", "high": "within_week", "moderate": "within_month", "low": "planned"}

FINDING_SCHEMA = """{
  "issue": "one sentence stating the problem in your domain",
  "assessment": "low | moderate | high | critical",
  "evidence": [ {"fact": "a fact taken from the tool results, with its numbers", "source_tool": "exact tool name"} ],
  "proposed_intervention": "what should be done, in your domain",
  "timeframe": "immediate | within_week | within_month | planned",
  "dependencies": ["things the other domains must take into account; empty list if none"]
}"""

COMMON_RULES = """You are one specialist agent in a multi-agent urban planning system for Bengaluru.
All data is synthetic demonstration data (except the OpenStreetMap roads and facilities); never present it as real municipal data.
Use ONLY the facts in the EVIDENCE section. Do not invent numbers, names or places.
Every item in "evidence" must quote a fact from one tool result and name that tool exactly in "source_tool".
Answer with a single JSON object that follows this schema and nothing else:
"""


def validate_finding(obj, allowed_tools: set) -> dict:
    """Check a finding (from Gemini or from rules) and return a cleaned copy. Raises ValueError if it is not valid."""
    if not isinstance(obj, dict):
        raise ValueError("finding is not a JSON object")
    text = lambda k: obj.get(k).strip() if isinstance(obj.get(k), str) and obj.get(k).strip() else None
    issue, intervention = text("issue"), text("proposed_intervention")
    if not issue or not intervention:
        raise ValueError("issue and proposed_intervention are required")
    if obj.get("assessment") not in ASSESSMENTS:
        raise ValueError(f"assessment must be one of {ASSESSMENTS}")
    if obj.get("timeframe") not in TIMEFRAMES:
        raise ValueError(f"timeframe must be one of {TIMEFRAMES}")
    evidence = obj.get("evidence")
    if not isinstance(evidence, list) or not 1 <= len(evidence) <= 8:
        raise ValueError("evidence must be a list of 1 to 8 items")
    clean_evidence = []
    for item in evidence:
        if not isinstance(item, dict) or not isinstance(item.get("fact"), str) or not item["fact"].strip():
            raise ValueError("every evidence item needs a fact")
        if item.get("source_tool") not in allowed_tools:
            raise ValueError(f"evidence cites tool {item.get('source_tool')!r} which was not run (ran: {sorted(allowed_tools)})")
        clean_evidence.append({"fact": item["fact"].strip(), "source_tool": item["source_tool"]})
    deps = obj.get("dependencies", [])
    if not isinstance(deps, list) or not all(isinstance(d, str) for d in deps):
        raise ValueError("dependencies must be a list of strings")
    return {"issue": issue, "assessment": obj["assessment"], "evidence": clean_evidence,
            "proposed_intervention": intervention, "timeframe": obj["timeframe"],
            "dependencies": [d.strip() for d in deps if d.strip()][:5]}


class RunLog:
    """Writes the steps of one agent run (or of the whole orchestration when run_id is None)."""

    def __init__(self, conn, orchestration_id: str, run_id: str | None):
        self.conn, self.orchestration_id, self.run_id = conn, orchestration_id, run_id

    def step(self, kind: str, name: str, payload=None, duration_ms=None):
        agent_store.add_step(self.conn, self.orchestration_id, self.run_id, kind, name, payload, duration_ms)


class SpecialistAgent:
    name = "agent"
    title = "Agent"
    responsibility = ""
    system_prompt = ""

    def plan(self, event: dict) -> list[tuple[str, dict]]:
        """The tools this agent calls for this event, as (tool name, arguments)."""
        raise NotImplementedError

    def rules(self, event: dict, evidence: dict) -> dict:
        """Deterministic finding used when Gemini is not available."""
        raise NotImplementedError

    def prompt(self, event: dict, evidence: dict) -> str:
        return (f"EVENT: {event['event_id']} ({event['event_type']}, severity {event['severity']}/10, "
                f"status {event['status']}, {event['data_source']} data)\n\n"
                f"YOUR RESPONSIBILITY: {self.responsibility}\n\n"
                f"EVIDENCE (results of the tools you called; allowed source_tool values: {sorted(evidence)}):\n"
                f"{json.dumps(evidence, default=str)}\n\nReturn the JSON finding now.")

    def run(self, toolbox, runlog: RunLog, llm, event: dict) -> dict:
        evidence = {}
        for tool, kwargs in self.plan(event):
            started = time.perf_counter()
            evidence[tool] = getattr(toolbox, tool)(**kwargs)
            runlog.step("tool_call", tool, {"args": kwargs, "result": evidence[tool]},
                        (time.perf_counter() - started) * 1000)

        finding, reasoning, model, llm_calls, error = None, "rules", None, 0, None
        if llm is not None:
            model, reasoning = llm.model, "gemini"
            prompt = f"{COMMON_RULES}{FINDING_SCHEMA}"
            try:
                started = time.perf_counter()
                llm_calls = 1
                obj, meta = llm.generate_json(f"{self.system_prompt}\n\n{prompt}", self.prompt(event, evidence))
                runlog.step("llm_call", model, {"purpose": f"{self.title}: interpret the evidence", **meta},
                            (time.perf_counter() - started) * 1000)
                finding = validate_finding(obj, set(evidence))
            except (LLMUnavailable, LLMBadOutput, ValueError) as exc:
                error, reasoning, finding = str(exc), "rules_fallback", None
                runlog.step("error", "gemini_failed", {"error": error, "action": "using the rule-based fallback"})
        if finding is None:
            finding = validate_finding(self.rules(event, evidence), set(evidence))
        return {"agent": self.name, "finding": finding, "reasoning": reasoning, "model": model,
                "llm_calls": llm_calls, "error": error, "tools": sorted(evidence)}