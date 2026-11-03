"""Traffic Agent: how congested the area is and when disruptive works should be scheduled."""
from backend.agents.base import SpecialistAgent

LEVELS = [(70, "severe", "high"), (50, "heavy", "high"), (30, "moderate", "moderate"), (0, "light", "low")]


class TrafficAgent(SpecialistAgent):
    name = "traffic"
    title = "Traffic Agent"
    responsibility = ("Assess traffic around the request from the traffic sensor readings received so far (0-100 congestion "
                      "index) and say how disruptive works here would be and when they should be scheduled.")
    system_prompt = ("You are the Traffic Agent. You judge congestion around a site and advise on scheduling and "
                     "diversions for works that disrupt traffic.")

    def plan(self, event):
        return [("get_request_details", {}),
                ("get_traffic_readings", {"radius_m": 500}),
                ("get_road_network_context", {"radius_m": 500})]

    def rules(self, event, ev):
        traffic, roads = ev["get_traffic_readings"], ev["get_road_network_context"]
        mean = traffic["mean"] if traffic["mean"] is not None else 0.0
        level, assessment = next((name, a) for threshold, name, a in LEVELS if mean >= threshold)
        main = sum(n for c, n in roads["by_class"].items() if c in ("primary", "secondary", "trunk", "tertiary"))
        evidence = [
            {"fact": f"{traffic['count']} traffic readings within {traffic['radius_m']} m, mean {traffic['mean']}, max {traffic['max']}",
             "source_tool": "get_traffic_readings"},
            {"fact": f"{roads['segments_within']} road segments within {roads['radius_m']} m, {main} main roads (diversion options)",
             "source_tool": "get_road_network_context"},
            {"fact": f"request {event['event_type']} with severity {event['severity']}/10", "source_tool": "get_request_details"},
        ]
        if level in ("severe", "heavy"):
            action = "Schedule works in the off-peak window (night or early morning) and prepare a signed diversion"
            timeframe = "within_week"
        elif level == "moderate":
            action = "Avoid peak hours and keep at least one lane open during works"
            timeframe = "within_month"
        else:
            action = "Works can proceed in normal hours with standard signage"
            timeframe = "planned"
        deps = [f"Works here would disrupt {level} traffic; the schedule must avoid peak hours"] if level in ("severe", "heavy") else []
        return {"issue": f"{level.capitalize()} traffic around the site (mean congestion index {traffic['mean']})",
                "assessment": assessment, "evidence": evidence, "proposed_intervention": action,
                "timeframe": timeframe, "dependencies": deps}