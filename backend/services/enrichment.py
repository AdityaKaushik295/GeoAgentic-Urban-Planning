"""
Geospatial enrichment and priority scoring: the "Geospatial Processing" and "Priority Calculation" stages.

compute_request_features() and score_priority() are pure functions that reproduce the Phase 2 notebook exactly
(constants come from phase2_config.json, which the notebook exported). The Enricher class wraps them as the
`enrich` hook of the Kafka consumer.

Streaming semantics: features that depend on OTHER events (nearby sensor readings, nearby requests) use only
the events received so far, so a live score never uses data from the future. After the whole stream has been
consumed, the context equals the full Phase 2 dataset and the scores match Phase 2.
"""
import json
import time
from datetime import datetime, timezone

import numpy as np

from backend.config import PHASE2_CONFIG
from backend.tools.spatial_tools import SpatialContext


def load_config(path=PHASE2_CONFIG) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def compute_request_features(ctx: SpatialContext, event: dict, cfg: dict, x=None, y=None) -> dict:
    """Geospatial features of one request (same definitions as Phase 2)."""
    if x is None:
        x, y = ctx.project(event["latitude"], event["longitude"])
    eid = event["event_id"]
    tank_dist, tank = ctx.nearest_tank(x, y)
    traffic_avg, traffic_n = ctx.sensor_stats("TRAFFIC", x, y, cfg["sensor_radius_m"])
    pressure_avg, pressure_n = ctx.sensor_stats("WATER_PRESSURE", x, y, cfg["sensor_radius_m"])
    level_avg, level_n = ctx.sensor_stats("WATER_LEVEL", x, y, cfg["sensor_radius_m"])
    return {
        "nearest_hospital_m": ctx.nearest_hospital_m(x, y),
        "nearest_school_m": ctx.nearest_school_m(x, y),
        "nearest_tank_m": tank_dist,
        "nearby_road_count": ctx.roads_within(x, y, cfg["road_buffer_m"]),
        "nearby_facility_count": ctx.facilities_within(x, y, cfg["facility_radius_m"]),
        "nearby_request_count": ctx.requests_within(x, y, cfg["density_radius_m"], exclude=eid),
        "nearest_tank_id": tank["tank_id"],
        "nearest_tank_utilization": float(tank["utilization_percent"]),
        "nearest_tank_capacity": int(tank["capacity_liters"]),
        "nearest_tank_stress_score": float(tank["stress_score"]),
        "nearest_tank_stress_level": tank["stress_level"],
        "nearest_tank_status": tank["status"],
        "traffic_avg": traffic_avg, "traffic_count": traffic_n,
        "water_pressure_avg": pressure_avg, "water_pressure_count": pressure_n,
        "water_level_sensor_avg": level_avg, "water_level_sensor_count": level_n,
    }


def score_priority(event: dict, feats: dict, cfg: dict) -> dict:
    """The Phase 2 priority score: four 0-100 components, weighted; missing components are skipped."""
    domain = cfg["domain"][event["event_type"]]
    severity_score = event["severity"] / 10 * 100
    facility_impact = 100 / (1 + feats["nearest_hospital_m"] / cfg["facility_decay_m"])
    complaint_density = min(100.0, feats["nearby_request_count"] / max(cfg["max_nearby_request_count"], 1) * 100)

    if domain == "ROAD":
        t = feats["traffic_avg"]
        domain_stress = None if t is None else min(100.0, max(0.0, t))
    else:
        lo, hi = cfg["pressure_range"]
        parts = [feats["nearest_tank_stress_score"]]
        if feats["water_pressure_avg"] is not None:
            parts.append(min(100.0, max(0.0, (hi - feats["water_pressure_avg"]) / (hi - lo) * 100)))
        if feats["water_level_sensor_avg"] is not None:
            parts.append(min(100.0, max(0.0, 100 - feats["water_level_sensor_avg"])))
        domain_stress = float(np.mean(parts))

    components = {"severity": severity_score, "domain_stress": domain_stress,
                  "facility_impact": facility_impact, "complaint_density": complaint_density}
    weights = cfg["weights"]
    used = {k: v for k, v in components.items() if v is not None}
    score = round(sum(weights[k] * v for k, v in used.items()) / sum(weights[k] for k in used), 2)

    upper_bounds, labels = cfg["priority_bins"][1:], cfg["priority_labels"]
    category = next(lab for ub, lab in zip(upper_bounds, labels) if score <= ub)
    return {
        "domain": domain,
        "request_class": cfg["request_class"][event["event_type"]],
        "is_active": 1 if event.get("status") != "Resolved" else 0,
        "severity_score": severity_score,
        "facility_impact_score": facility_impact,
        "complaint_density_score": complaint_density,
        "domain_stress_score": domain_stress,
        "priority_score": score,
        "priority_category": category,
    }


class Enricher:
    """The consumer's `enrich` hook. Sensors update the live context; requests are enriched and scored."""

    def __init__(self, ctx: SpatialContext, cfg: dict):
        self.ctx, self.cfg = ctx, cfg

    def __call__(self, event: dict) -> dict:
        x, y = self.ctx.project(event["latitude"], event["longitude"])
        if event["event_category"] == "SENSOR":
            self.ctx.add_sensor(event["event_id"], event["event_type"], x, y, event["value"])
            return {"stages": {}}

        t0 = time.perf_counter()
        feats = compute_request_features(self.ctx, event, self.cfg, x, y)
        t1 = time.perf_counter()
        enriched_at = _now_iso()
        scores = score_priority(event, feats, self.cfg)
        t2 = time.perf_counter()
        prioritised_at = _now_iso()
        self.ctx.add_request(event["event_id"], x, y)       # added AFTER scoring: a request never counts itself
        row = {**feats, **scores, "enrich_ms": round((t1 - t0) * 1000, 3), "priority_ms": round((t2 - t1) * 1000, 3)}
        return {"stages": {"ENRICHED": enriched_at, "PRIORITISED": prioritised_at}, "enriched": row}


def build_enricher(conn) -> Enricher:
    """Load the reference data, rebuild the live context from SQLite, and return the consumer hook."""
    started = time.perf_counter()
    ctx = SpatialContext.load()
    restored = ctx.load_live(conn)
    print(f"Enrichment ready: {ctx.road_count:,} road segments, {len(ctx.tanks)} tanks loaded, "
          f"{restored} stored events restored ({time.perf_counter() - started:.1f}s)")
    return Enricher(ctx, load_config())