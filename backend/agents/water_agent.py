"""Water Agent: water shortages, pipeline leaks, new tanks, and water assets near road works."""
from backend.agents.base import SpecialistAgent, TIMEFRAME_BY_ASSESSMENT

WATER_TYPES = ["WATER_SHORTAGE", "PIPELINE_LEAK", "NEW_WATER_TANK"]


class WaterAgent(SpecialistAgent):
    name = "water"
    title = "Water Agent"
    responsibility = ("Assess the water side of the request: how stressed the nearest tanks are (utilization, level, "
                      "deficit, status), what the pressure and level sensors show, and other water complaints nearby.")
    system_prompt = ("You are the Water Agent. You judge water shortages, pipeline leaks, new tank proposals and "
                     "whether water infrastructure near other works is at risk.")

    def plan(self, event):
        return [("get_request_details", {}),
                ("get_nearby_tanks", {"radius_m": 1500}),
                ("get_water_sensor_readings", {"radius_m": 500}),
                ("get_nearby_requests", {"radius_m": 1000, "types": WATER_TYPES})]

    def rules(self, event, ev):
        sev, etype = event["severity"], event["event_type"]
        tanks, sensors, nearby = ev["get_nearby_tanks"]["tanks"], ev["get_water_sensor_readings"], ev["get_nearby_requests"]
        tank = tanks[0]
        pressure, level = sensors["pressure"], sensors["level"]
        stress = tank["stress_score"]

        points = (2 if sev >= 8 else 1 if sev >= 5 else 0) + (2 if stress >= 80 else 1 if stress >= 60 else 0)
        if pressure["mean"] is not None and pressure["mean"] < 30:
            points += 1
        if tank["supply_deficit_liters"] > 0:
            points += 1
        assessment = "critical" if points >= 5 else "high" if points >= 3 else "moderate" if points >= 1 else "low"

        evidence = [
            {"fact": f"{etype} with severity {sev}/10, status {event['status']}", "source_tool": "get_request_details"},
            {"fact": (f"nearest tank {tank['tank_id']} at {tank['distance_m']} m: utilization {tank['utilization_percent']}%, "
                      f"water level {tank['water_level_percent']}%, status {tank['status']}, stress {tank['stress_score']} ({tank['stress_level']}), "
                      f"supply deficit {tank['supply_deficit_liters']} L"), "source_tool": "get_nearby_tanks"},
            {"fact": f"{nearby['count']} water-related requests within {nearby['radius_m']} m", "source_tool": "get_nearby_requests"},
        ]
        if pressure["count"] or level["count"]:
            evidence.append({"fact": (f"pressure readings: {pressure['count']} (mean {pressure['mean']}); "
                                      f"level readings: {level['count']} (mean {level['mean']})"),
                             "source_tool": "get_water_sensor_readings"})

        deps = []
        if etype == "NEW_WATER_TANK":
            issue = f"New tank proposed where the nearest existing tank ({tank['tank_id']}) is at {tank['stress_level']} stress"
            action = ("Prioritise the new tank; relieve the stressed tank first by rebalancing supply" if stress >= 60
                      else "Study demand growth before committing to a new tank; existing capacity is adequate")
            timeframe = "planned"
        elif etype == "PIPELINE_LEAK":
            issue = f"Pipeline leak near tank {tank['tank_id']} (stress {tank['stress_level']})"
            action = "Isolate and repair the leaking section, then restore supply; plan the excavation with the road team"
            deps.append("Repair needs road excavation; coordinate closure with the Road and Traffic Agents")
            timeframe = TIMEFRAME_BY_ASSESSMENT[assessment]
        else:
            issue = f"Water shortage near tank {tank['tank_id']}, utilization {tank['utilization_percent']}% ({tank['stress_level']})"
            action = ("Arrange tanker supply now and rebalance load from the overloaded tank" if assessment in ("high", "critical")
                      else "Monitor the tank and schedule a supply check")
            timeframe = TIMEFRAME_BY_ASSESSMENT[assessment]
        if event["event_type"] in ("ROAD_DAMAGE", "NEW_ROAD"):          # invoked for a road job near a stressed tank
            issue = f"Road works at this site are close to tank {tank['tank_id']} (stress {tank['stress_level']}, {tank['distance_m']} m away)"
            action = "Protect the tank's supply lines during the works and avoid shutdowns while its utilization is high"
            deps.append("Road works must not interrupt supply from a stressed tank")
            timeframe = TIMEFRAME_BY_ASSESSMENT[assessment]
        return {"issue": issue, "assessment": assessment, "evidence": evidence, "proposed_intervention": action,
                "timeframe": timeframe, "dependencies": deps}