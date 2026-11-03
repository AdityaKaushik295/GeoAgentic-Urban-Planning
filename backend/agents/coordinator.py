"""
Planning Coordinator: receives the structured findings of the specialist agents that actually ran, compares
them, finds dependencies between domains, and produces ONE recommendation.

Like the specialists it makes one Gemini call and has a rule-based fallback; the result is validated so that it can
only refer to agents that really took part.
"""
import json
import time

from backend.agents.base import ASSESSMENTS, RunLog
from backend.agents.llm import LLMBadOutput, LLMUnavailable

DECISIONS = ("proceed", "proceed_with_conditions", "defer", "escalate")
PRIORITIES = ("low", "medium", "high", "critical")
PRIORITY_OF = {"low": "low", "moderate": "medium", "high": "high", "critical": "critical"}
STEP_ORDER = ["water", "traffic", "road"]          # protect water assets first, then plan traffic, then do the road work

PLAN_SCHEMA = """{
  "decision": "proceed | proceed_with_conditions | defer | escalate",
  "summary": "two sentences: what should happen and why",
  "priority": "low | medium | high | critical",
  "action_plan": [ {"action": "concrete step", "owner": "one of the agents that ran, or coordinator", "timeframe": "immediate | within_week | within_month | planned"} ],
  "conflicts_and_dependencies": [ {"between": ["agents involved"], "issue": "the dependency or conflict", "resolution": "how the plan resolves it"} ],
  "supporting_findings": [ {"agent": "agent that ran", "used": "which of its findings you relied on"} ],
  "rationale": "how you combined the findings and why the order of the action plan is right"
}"""


def validate_plan(obj, ran: list[str]) -> dict:
    allowed = set(ran)
    if not isinstance(obj, dict):
        raise ValueError("plan is not a JSON object")
    s = lambda v: v.strip() if isinstance(v, str) and v.strip() else None
    if obj.get("decision") not in DECISIONS:
        raise ValueError(f"decision must be one of {DECISIONS}")
    if obj.get("priority") not in PRIORITIES:
        raise ValueError(f"priority must be one of {PRIORITIES}")
    if not s(obj.get("summary")) or not s(obj.get("rationale")):
        raise ValueError("summary and rationale are required")
    plan = obj.get("action_plan")
    if not isinstance(plan, list) or not 1 <= len(plan) <= 8:
        raise ValueError("action_plan must have 1 to 8 steps")
    steps = []
    for i, st in enumerate(plan, start=1):
        if not isinstance(st, dict) or not s(st.get("action")) or not s(st.get("timeframe")):
            raise ValueError("every step needs an action and a timeframe")
        if st.get("owner") not in allowed | {"coordinator"}:
            raise ValueError(f"step owner {st.get('owner')!r} did not take part (ran: {sorted(allowed)})")
        steps.append({"step": i, "action": st["action"].strip(), "owner": st["owner"], "timeframe": st["timeframe"].strip()})
    conflicts = []
    for c in obj.get("conflicts_and_dependencies", []) or []:
        if not isinstance(c, dict) or not isinstance(c.get("between"), list) or not c["between"] or not s(c.get("issue")):
            raise ValueError("every conflict needs 'between' (non-empty list) and an issue")
        if not set(c["between"]) <= allowed | {"coordinator"}:
            raise ValueError(f"conflict refers to agents that did not take part: {c['between']}")
        conflicts.append({"between": c["between"], "issue": c["issue"].strip(), "resolution": (s(c.get("resolution")) or "")})
    support = []
    for f in obj.get("supporting_findings", []) or []:
        if not isinstance(f, dict) or f.get("agent") not in allowed or not s(f.get("used")):
            raise ValueError(f"supporting_findings must refer to agents that ran: {sorted(allowed)}")
        support.append({"agent": f["agent"], "used": f["used"].strip()})
    return {"decision": obj["decision"], "summary": obj["summary"].strip(), "priority": obj["priority"],
            "action_plan": steps, "conflicts_and_dependencies": conflicts, "supporting_findings": support,
            "rationale": obj["rationale"].strip()}


class PlanningCoordinator:
    name = "coordinator"
    title = "Planning Coordinator"
    system_prompt = ("You are the Planning Coordinator of a multi-agent urban planning system for Bengaluru. You receive the "
                     "structured findings of specialist agents, compare them, find dependencies or conflicts between domains "
                     "(for example road works near a stressed water tank), and produce one prioritised recommendation. "
                     "Use ONLY the findings you are given and refer ONLY to agents that appear in them. All data is synthetic "
                     "demonstration data (except OpenStreetMap geography). Answer with a single JSON object following this schema:\n")

    def prompt(self, event: dict, routing: dict, findings: dict) -> str:
        return (f"EVENT: {event['event_id']} ({event['event_type']}, severity {event['severity']}/10, priority score "
                f"{event['priority_score']} = {event['priority_category']})\n\n"
                f"AGENTS THAT RAN (use only these as owners): {sorted(findings)}\n"
                f"WHY THEY WERE SELECTED: {json.dumps(routing['selected'])}\n"
                f"AGENTS NOT CALLED: {json.dumps(routing['skipped'])}\n\n"
                f"SPECIALIST FINDINGS:\n{json.dumps(findings)}\n\nReturn the JSON recommendation now.")

    def rules(self, event: dict, findings: dict) -> dict:
        ran = sorted(findings, key=lambda a: STEP_ORDER.index(a) if a in STEP_ORDER else 99)
        worst = max((f["assessment"] for f in findings.values()), key=ASSESSMENTS.index)
        priority = PRIORITY_OF[worst]
        steps = [{"step": i, "action": findings[a]["proposed_intervention"], "owner": a, "timeframe": findings[a]["timeframe"]}
                 for i, a in enumerate(ran, start=1)]
        conflicts = []
        for a in ran:
            for dep in findings[a]["dependencies"]:
                conflicts.append({"between": [a] + [b for b in ran if b != a], "issue": dep,
                                  "resolution": "sequenced in the action plan: " + " -> ".join(ran)})
        decision = "escalate" if priority == "critical" else ("proceed_with_conditions" if conflicts else "proceed")
        summary = (f"{event['event_type']} {event['event_id']} is {priority} priority. "
                   + " ".join(f"{a.capitalize()}: {findings[a]['issue']}." for a in ran[:2]))
        return {"decision": decision, "summary": summary, "priority": priority, "action_plan": steps,
                "conflicts_and_dependencies": conflicts,
                "supporting_findings": [{"agent": a, "used": findings[a]["issue"]} for a in ran],
                "rationale": (f"Combined {len(ran)} specialist finding(s); the overall priority is the highest assessment ({worst}). "
                              f"Steps are ordered {' -> '.join(ran)} so that water assets are protected before traffic is planned and road works start.")}

    def run(self, runlog: RunLog, llm, event: dict, routing: dict, findings: dict) -> dict:
        ran = sorted(findings)
        plan, reasoning, model, llm_calls, error = None, "rules", None, 0, None
        if llm is not None:
            model, reasoning, llm_calls = llm.model, "gemini", 1
            try:
                started = time.perf_counter()
                obj, meta = llm.generate_json(self.system_prompt + PLAN_SCHEMA, self.prompt(event, routing, findings))
                runlog.step("llm_call", model, {"purpose": "Planning Coordinator: combine the findings", **meta},
                            (time.perf_counter() - started) * 1000)
                plan = validate_plan(obj, ran)
            except (LLMUnavailable, LLMBadOutput, ValueError) as exc:
                error, reasoning, plan = str(exc), "rules_fallback", None
                runlog.step("error", "gemini_failed", {"error": error, "action": "using the rule-based fallback"})
        if plan is None:
            plan = validate_plan(self.rules(event, findings), ran)
        return {"agent": self.name, "plan": plan, "reasoning": reasoning, "model": model,
                "llm_calls": llm_calls, "error": error}