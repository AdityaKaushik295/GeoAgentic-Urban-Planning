"""
The tools the agents use. Every tool is a plain function over REAL data: the spatial context (roads, facilities,
tanks, sensor readings and requests received so far) and the SQLite tables written by the consumer.
Tools return small JSON-friendly dicts; nothing here calls an LLM.
"""
import numpy as np

TOOL_DESCRIPTIONS = {
    "get_request_details": "The request itself: type, severity, status, location and its priority score with components.",
    "get_road_network_context": "Number of road segments around the request, by road class.",
    "get_nearby_requests": "Other requests around the location (type, severity, status, priority, distance).",
    "get_nearby_facilities": "Hospitals, clinics, schools etc. around the location with names and distances.",
    "get_traffic_readings": "Traffic sensor readings received so far near the location.",
    "get_nearby_tanks": "Water tanks near the location with utilization, level, status, stress and deficit.",
    "get_water_sensor_readings": "Water pressure and water level sensor readings received so far near the location.",
}


def _r(value, digits=1):
    return None if value is None else round(float(value), digits)


def _stats(values: np.ndarray) -> dict:
    if len(values) == 0:
        return {"count": 0, "mean": None, "min": None, "max": None}
    return {"count": int(len(values)), "mean": _r(values.mean()), "min": _r(values.min()), "max": _r(values.max())}


class ToolBox:
    """Tools bound to ONE event (the request the agents are analysing)."""

    def __init__(self, ctx, conn, event_id: str):
        self.ctx, self.conn, self.event_id = ctx, conn, event_id
        row = conn.execute(
            """SELECT e.*, r.* FROM events e JOIN enriched_requests r ON r.event_id = e.event_id
               WHERE e.event_id = ?""", (event_id,)).fetchone()
        if row is None:
            raise LookupError(f"{event_id} is not an enriched request in the database")
        self.row = dict(row)
        self.x, self.y = ctx.project(self.row["latitude"], self.row["longitude"])

    # ------------------------------------------------------------------ tools
    def get_request_details(self) -> dict:
        r = self.row
        return {
            "event_id": r["event_id"], "event_type": r["event_type"], "severity": r["severity"], "status": r["status"],
            "description": r["description"], "latitude": round(r["latitude"], 5), "longitude": round(r["longitude"], 5),
            "data_source": r["data_source"],
            "priority": {"score": r["priority_score"], "category": r["priority_category"],
                         "severity_score": _r(r["severity_score"]), "domain_stress_score": _r(r["domain_stress_score"]),
                         "facility_impact_score": _r(r["facility_impact_score"]),
                         "complaint_density_score": _r(r["complaint_density_score"])},
            "context": {"nearest_hospital_m": _r(r["nearest_hospital_m"], 0), "nearest_school_m": _r(r["nearest_school_m"], 0),
                        "nearest_tank_id": r["nearest_tank_id"], "nearest_tank_m": _r(r["nearest_tank_m"], 0),
                        "nearby_road_segments_500m": r["nearby_road_count"],
                        "nearby_facilities_1km": r["nearby_facility_count"],
                        "nearby_requests_500m": r["nearby_request_count"]},
        }

    def get_road_network_context(self, radius_m: int = 500) -> dict:
        by_class = self.ctx.road_classes_within(self.x, self.y, radius_m)
        return {"radius_m": radius_m, "segments_within": sum(by_class.values()), "by_class": by_class}

    def get_nearby_requests(self, radius_m: int = 500, types=None, limit: int = 8) -> dict:
        store = self.ctx.requests
        hits = store.within(self.x, self.y, radius_m, exclude=self.event_id)
        if len(hits) == 0:
            return {"radius_m": radius_m, "count": 0, "by_type": {}, "nearest": []}
        ids = [store.keys[i] for i in hits]
        dist = np.sqrt((store.x[hits] - self.x) ** 2 + (store.y[hits] - self.y) ** 2)
        marks = ",".join("?" * len(ids))
        info = {r["event_id"]: dict(r) for r in self.conn.execute(
            f"""SELECT e.event_id, e.event_type, e.severity, e.status, r.priority_score
                FROM events e LEFT JOIN enriched_requests r ON r.event_id = e.event_id
                WHERE e.event_id IN ({marks})""", ids)}
        rows = []
        for eid, d in zip(ids, dist):
            if eid in info and (not types or info[eid]["event_type"] in types):
                rows.append({**info[eid], "distance_m": round(float(d))})
        rows.sort(key=lambda r: r["distance_m"])
        by_type = {}
        for r in rows:
            by_type[r["event_type"]] = by_type.get(r["event_type"], 0) + 1
        return {"radius_m": radius_m, "count": len(rows), "by_type": by_type, "nearest": rows[:limit]}

    def get_nearby_facilities(self, radius_m: int = 1000, kinds=None, limit: int = 6) -> dict:
        nearest, by_kind = self.ctx.facilities_near(self.x, self.y, radius_m, kinds, limit)
        return {"radius_m": radius_m, "count_by_type": by_kind, "nearest": nearest}

    def get_traffic_readings(self, radius_m: int = 500) -> dict:
        ids, values, dist = self.ctx.sensor_readings("TRAFFIC", self.x, self.y, radius_m)
        order = np.argsort(dist)[:5]
        return {"radius_m": radius_m, "note": "readings received so far (0-100 congestion index)", **_stats(values),
                "nearest": [{"sensor_event": ids[i], "value": _r(values[i]), "distance_m": round(float(dist[i]))}
                            for i in order]}

    def get_nearby_tanks(self, radius_m: int = 1500, limit: int = 5) -> dict:
        tanks = self.ctx.tanks_within(self.x, self.y, radius_m)[:limit]
        if not tanks:
            dist, tank = self.ctx.nearest_tank(self.x, self.y)
            tanks, note = [{**tank, "distance_m": dist}], f"no tank within {radius_m} m; nearest shown"
        else:
            note = None
        out = [{"tank_id": t["tank_id"], "distance_m": round(t["distance_m"]), "capacity_liters": int(t["capacity_liters"]),
                "utilization_percent": _r(t["utilization_percent"]), "water_level_percent": _r(t["water_level_percent"]),
                "status": t["status"], "stress_level": t["stress_level"], "stress_score": _r(t["stress_score"]),
                "supply_deficit_liters": int(t["supply_deficit_liters"])} for t in tanks]
        return {"radius_m": radius_m, "note": note, "tanks": out}

    def get_water_sensor_readings(self, radius_m: int = 500) -> dict:
        out = {"radius_m": radius_m, "note": "readings received so far"}
        for key, sensor_type in (("pressure", "WATER_PRESSURE"), ("level", "WATER_LEVEL")):
            _, values, _ = self.ctx.sensor_readings(sensor_type, self.x, self.y, radius_m)
            out[key] = _stats(values)
        return out