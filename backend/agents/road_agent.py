"""Road Agent: road damage, new roads, and the road works that other jobs (such as pipeline repairs) require."""
from backend.agents.base import SpecialistAgent, TIMEFRAME_BY_ASSESSMENT

ROAD_TYPES = ["ROAD_DAMAGE", "NEW_ROAD"]


class RoadAgent(SpecialistAgent):
    name = "road"
    title = "Road Agent"
    responsibility = ("Assess the road side of the request: condition and severity, the surrounding road network, "
                      "other road requests nearby that could be bundled, and facilities whose access must be kept open.")
    system_prompt = ("You are the Road Agent. You judge road damage, road construction needs and the road works "
                     "that other infrastructure jobs (for example pipeline repairs) would require.")

    def plan(self, event):
        return [("get_request_details", {}),
                ("get_road_network_context", {"radius_m": 500}),
                ("get_nearby_requests", {"radius_m": 500, "types": ROAD_TYPES}),
                ("get_nearby_facilities", {"radius_m": 1000, "kinds": ["hospital", "clinic", "school", "fire_station"]})]

    def rules(self, event, ev):
        sev, etype = event["severity"], event["event_type"]
        roads, nearby, fac = ev["get_road_network_context"], ev["get_nearby_requests"], ev["get_nearby_facilities"]
        segments, n_near = roads["segments_within"], nearby["count"]
        main = sum(n for c, n in roads["by_class"].items() if c in ("primary", "secondary", "trunk", "tertiary"))

        assessment = ("critical" if sev >= 9 or (sev >= 8 and n_near >= 3) else
                      "high" if sev >= 7 else "moderate" if sev >= 4 else "low")
        evidence = [
            {"fact": f"{etype} with severity {sev}/10, status {event['status']}", "source_tool": "get_request_details"},
            {"fact": f"{segments} road segments within {roads['radius_m']} m, {main} of them main roads", "source_tool": "get_road_network_context"},
            {"fact": f"{n_near} other road requests within {nearby['radius_m']} m", "source_tool": "get_nearby_requests"},
        ]
        if fac["nearest"]:
            f = fac["nearest"][0]
            evidence.append({"fact": f"nearest sensitive facility: {f['name']} ({f['type']}) at {f['distance_m']} m",
                             "source_tool": "get_nearby_facilities"})
        deps = [f"Keep access to {fac['nearest'][0]['name']} open during works"] if fac["nearest"] and fac["nearest"][0]["distance_m"] <= 500 else []

        if etype == "NEW_ROAD":
            issue = f"New road requested in an area that already has {segments} road segments within 500 m"
            action = "Commission a feasibility and connectivity study before any construction; check whether upgrading existing links is enough"
            assessment = "moderate" if sev >= 4 else "low"
            timeframe = "planned"
        elif etype == "PIPELINE_LEAK":
            issue = f"Repairing the pipeline leak will require excavating roads (about {segments} segments around the site)"
            action = "Plan trenching and road reinstatement together with the pipeline repair; agree the closure with the traffic and water teams"
            deps.append("Excavation timing depends on the Water Agent's repair schedule")
            timeframe = TIMEFRAME_BY_ASSESSMENT[assessment]
        else:
            issue = f"Road damage of severity {sev}/10 with {n_near} other road requests within 500 m"
            action = ("Dispatch an inspection crew and schedule patching or resurfacing" +
                      (f", bundling the {n_near} nearby road requests into one work order" if n_near else ""))
            timeframe = TIMEFRAME_BY_ASSESSMENT[assessment]
        return {"issue": issue, "assessment": assessment, "evidence": evidence, "proposed_intervention": action,
                "timeframe": timeframe, "dependencies": deps}