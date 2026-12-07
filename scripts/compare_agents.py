"""
Gemini against rules, on the SAME High-priority events, without touching your main database.

Each mode runs on its own copy of the database (so neither overwrites the other's orchestrations), then the
two are compared: decision and per-agent assessment agreement, latency, Gemini calls per event, fallback rate.

    python -m scripts.compare_agents --events 5            # needs GEMINI_API_KEY; ~3 Gemini calls per event
    python -m scripts.compare_agents --events 5 --fake     # dry run with a scripted fake Gemini (no key, no quota)

The source database needs events already streamed (any run of the consumer). Kafka does not need to be running.
Results: docs/evaluation_agents.md and docs/evaluation_agents.json.
Quota: the default 8 requests/min limiter applies, so 5 events take a couple of minutes.
"""
import argparse
import json
import shutil
import sqlite3
import tempfile
import time
from collections import Counter
from pathlib import Path

from backend.config import DB_PATH, ROOT
from backend.database import agent_store, db


def pick_events(src: Path, n: int) -> list[str]:
    conn = sqlite3.connect(src)
    rows = conn.execute("""SELECT event_id FROM enriched_requests WHERE priority_category='High' AND is_active=1
                           ORDER BY priority_score DESC LIMIT ?""", (n,)).fetchall()
    conn.close()
    return [r[0] for r in rows]


def snapshot(src: Path, label: str) -> Path:
    """Consistent copy of a live WAL database (sqlite backup API, safe while the consumer writes)."""
    dst = Path(tempfile.mkdtemp(prefix=f"compare_{label}_")) / "urban.db"
    s, d = sqlite3.connect(src), sqlite3.connect(dst)
    s.backup(d)
    s.close(), d.close()
    return dst


def run_mode(path: Path, events: list[str], llm, log) -> dict:
    from backend.services.enrichment import build_enricher
    from backend.services.planning_service import PlanningService
    conn = db.connect(path)
    service = PlanningService(build_enricher(conn).ctx, lambda: db.connect(path), llm)
    out = {}
    for eid in events:
        t0 = time.perf_counter()
        try:
            service.run_event(eid)
            error = None
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        d = agent_store.get_orchestration(conn, eid)
        runs = d["runs"] if d else []
        out[eid] = {
            "seconds": round(time.perf_counter() - t0, 2), "error": error,
            "decision": (d["orchestration"]["final"] or {}).get("recommendation", {}).get("decision") if d and d["orchestration"]["final"] else None,
            "assessments": {r["agent"]: (r["output"] or {}).get("assessment") for r in runs if r["role"] == "specialist"},
            "reasoning": {r["agent"]: r["reasoning"] for r in runs},
            "llm_calls": sum(r["llm_calls"] or 0 for r in runs)}
        log(f"   {eid}: {out[eid]['decision']} in {out[eid]['seconds']}s, {out[eid]['llm_calls']} LLM calls, {out[eid]['reasoning']}")
    conn.close()
    return out


def compare(rules: dict, llm: dict) -> dict:
    events = list(rules)
    both = [e for e in events if rules[e]["decision"] and llm[e]["decision"]]
    pairs = [(rules[e]["assessments"].get(a), llm[e]["assessments"].get(a)) for e in events for a in rules[e]["assessments"]]
    pairs = [p for p in pairs if p[0] and p[1]]
    reasoning = Counter(v for e in events for v in llm[e]["reasoning"].values())
    total_runs = sum(reasoning.values())
    return {
        "events": len(events),
        "decision_agreement": f"{sum(rules[e]['decision'] == llm[e]['decision'] for e in both)}/{len(both)}",
        "assessment_agreement": f"{sum(a == b for a, b in pairs)}/{len(pairs)}",
        "decisions_rules": dict(Counter(rules[e]["decision"] for e in events)),
        "decisions_llm": dict(Counter(llm[e]["decision"] for e in events)),
        "avg_seconds_rules": round(sum(rules[e]["seconds"] for e in events) / max(1, len(events)), 2),
        "avg_seconds_llm": round(sum(llm[e]["seconds"] for e in events) / max(1, len(events)), 2),
        "llm_calls_per_event": round(sum(llm[e]["llm_calls"] for e in events) / max(1, len(events)), 2),
        "llm_reasoning_labels": dict(reasoning),
        "fallback_rate": f"{reasoning.get('rules_fallback', 0)}/{total_runs}",
        "failed_events": {"rules": [e for e in events if rules[e]["error"]], "llm": [e for e in events if llm[e]["error"]]},
    }


def write_report(summary, rules, llm, model, fake):
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "evaluation_agents.json").write_text(json.dumps(
        {"summary": summary, "rules": rules, "llm": llm, "model": model, "fake_llm": fake}, indent=1))
    lines = ["# Agents: Gemini against rules", "",
             ("**DRY RUN with a scripted fake Gemini - these numbers say nothing about Gemini.**\n" if fake else "") +
             f"Model: `{model}`. Same {summary['events']} High-priority events, each mode on its own database copy.", "",
             "| metric | value |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in summary.items()]
    lines += ["", "| event | rules decision | Gemini decision | Gemini labels | Gemini calls | s (rules / Gemini) |", "|---|---|---|---|---|---|"]
    lines += [f"| {e} | {rules[e]['decision']} | {llm[e]['decision']} | {', '.join(f'{a}={r}' for a, r in llm[e]['reasoning'].items())} "
              f"| {llm[e]['llm_calls']} | {rules[e]['seconds']} / {llm[e]['seconds']} |" for e in rules]
    (ROOT / "docs" / "evaluation_agents.md").write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=5)
    ap.add_argument("--db", type=Path, default=DB_PATH, help="source database (only read)")
    ap.add_argument("--fake", action="store_true", help="use the scripted fake Gemini from the tests (no API calls)")
    args = ap.parse_args()

    events = pick_events(args.db, args.events)
    if not events:
        raise SystemExit("No High-priority open requests in the database: stream some events first.")
    if args.fake:
        from tests.test_agents import FakeLLM
        llm, model = FakeLLM(), "fake-gemini"
    else:
        from backend.agents.llm import make_client
        llm, desc = make_client("llm")            # raises if no key: we never silently compare rules with rules
        model = llm.model
    print(f"Comparing on {len(events)} events: {events}")
    print("rules mode:")
    rules = run_mode(snapshot(args.db, "rules"), events, None, print)
    print(f"{model}:")
    llm_res = run_mode(snapshot(args.db, "llm"), events, llm, print)
    summary = compare(rules, llm_res)
    write_report(summary, rules, llm_res, model, args.fake)
    print(json.dumps(summary, indent=1))
    print("Written docs/evaluation_agents.md and docs/evaluation_agents.json")


if __name__ == "__main__":
    main()
