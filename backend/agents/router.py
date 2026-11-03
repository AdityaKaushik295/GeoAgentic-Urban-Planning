"""
The orchestration rule: which specialist agents does THIS event need?

The router is deterministic and explains itself. Both the agents it selects and the agents it skips
(with the reason) are stored and shown on the Agent Collaboration page. Agents that are not selected are never called.
"""
from backend.config import CONGESTED_TRAFFIC, TANK_DEPENDENCY_RADIUS_M, TANK_DEPENDENCY_STRESS

ROAD_EVENTS = {"ROAD_DAMAGE", "NEW_ROAD"}
WATER_EVENTS = {"WATER_SHORTAGE", "PIPELINE_LEAK", "NEW_WATER_TANK"}


def route(row: dict) -> dict:
    """`row` is the event joined with its enriched features (as loaded by the ToolBox)."""
    etype = row["event_type"]
    selected, skipped = [], []

    def pick(agent, reason):
        selected.append({"agent": agent, "reason": reason})

    def skip(agent, reason):
        skipped.append({"agent": agent, "reason": reason})

    traffic_n, traffic_avg = row["traffic_count"], row["traffic_avg"]
    tank_m, tank_stress = row["nearest_tank_m"], row["nearest_tank_stress_score"]

    if etype in ROAD_EVENTS:
        pick("road", f"{etype} is a road request")
        if traffic_n > 0:
            pick("traffic", f"{traffic_n} traffic sensor readings within 500 m (mean {traffic_avg:.0f}), so works would affect traffic")
        else:
            skip("traffic", "no traffic sensor reading within 500 m has been received yet")
        if tank_m <= TANK_DEPENDENCY_RADIUS_M and tank_stress >= TANK_DEPENDENCY_STRESS:
            pick("water", f"cross-domain dependency: tank {row['nearest_tank_id']} is {tank_m:.0f} m from the site "
                          f"with stress {tank_stress:.0f} (limit {TANK_DEPENDENCY_STRESS})")
        else:
            why = (f"nearest tank {row['nearest_tank_id']} is {tank_m:.0f} m away (limit {TANK_DEPENDENCY_RADIUS_M} m)"
                   if tank_m > TANK_DEPENDENCY_RADIUS_M else f"nearest tank stress {tank_stress:.0f} is below {TANK_DEPENDENCY_STRESS}")
            skip("water", f"no water dependency: {why}")
    elif etype in WATER_EVENTS:
        pick("water", f"{etype} is a water request")
        if etype == "PIPELINE_LEAK":
            if row["nearby_road_count"] > 0:
                pick("road", f"repairing a pipeline leak needs excavation; {row['nearby_road_count']} road segments within 500 m")
            else:
                skip("road", "no road segments within 500 m")
            if traffic_n > 0 and traffic_avg >= CONGESTED_TRAFFIC:
                pick("traffic", f"excavation in congested area (mean traffic {traffic_avg:.0f} from {traffic_n} readings)")
            else:
                skip("traffic", "area is not congested or has no traffic readings yet" if traffic_n else
                     "no traffic sensor reading within 500 m has been received yet")
        else:
            skip("road", f"{etype} needs no road works")
            skip("traffic", f"{etype} does not disrupt traffic")
    else:
        raise ValueError(f"no routing rule for event type {etype}")

    if selected:
        pick("coordinator", f"combines the findings of {len(selected)} specialist agent(s)")
    return {"event_type": etype, "selected": selected, "skipped": skipped}


def specialists(routing: dict) -> list[str]:
    return [s["agent"] for s in routing["selected"] if s["agent"] != "coordinator"]