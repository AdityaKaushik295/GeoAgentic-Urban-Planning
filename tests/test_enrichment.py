"""
Tests the geospatial enrichment and priority scoring WITHOUT Kafka:
  1. PARITY   with the full Phase 2 context the live code reproduces every Phase 2 value
  2. STREAM   events processed one by one through the consumer use only what has arrived so far
  3. REPLAY   re-processing the stream changes nothing
Run from the project root:   python -m tests.test_enrichment
"""
import math
import tempfile
import time
from collections import namedtuple
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import TopicPartition

from backend.config import REQUESTS_CSV, SENSORS_CSV
from backend.database import db
from backend.services.enrichment import Enricher, compute_request_features, load_config, score_priority
from backend.streaming import consumer as cons
from backend.streaming import producer as prod
from backend.tools.spatial_tools import PointStore, SpatialContext

Record = namedtuple("Record", "partition offset value timestamp")
TP = TopicPartition("urban.events", 0)

FLOAT_COLS = ["nearest_hospital_m", "nearest_school_m", "nearest_tank_m", "nearest_tank_utilization",
              "nearest_tank_stress_score", "traffic_avg", "water_pressure_avg", "water_level_sensor_avg",
              "severity_score", "facility_impact_score", "complaint_density_score", "domain_stress_score"]
EXACT_COLS = ["nearby_road_count", "nearby_facility_count", "nearby_request_count", "nearest_tank_id",
              "nearest_tank_capacity", "nearest_tank_stress_level", "nearest_tank_status", "traffic_count",
              "water_pressure_count", "water_level_sensor_count", "domain", "request_class", "priority_category"]


class FakeConsumer:
    def __init__(self, records):
        self.queue = [records[i:i + 25] for i in range(0, len(records), 25)]
    def assignment(self): return {TP}
    def paused(self): return set()
    def pause(self, *a): pass
    def resume(self, *a): pass
    def poll(self, timeout_ms=0, max_records=None): return {TP: self.queue.pop(0)} if self.queue else {}
    def commit(self): pass


def req_event(row) -> dict:
    return {"event_id": row.request_id, "event_type": row.request_type, "latitude": row.latitude,
            "longitude": row.longitude, "severity": int(row.severity), "status": row.status}


def reset_live(ctx):
    ctx.sensors, ctx.requests = {}, PointStore()


def fill_full_context(ctx, requests, sensors):
    reset_live(ctx)
    for s in sensors.itertuples():
        x, y = ctx.project(s.latitude, s.longitude)
        ctx.add_sensor(s.event_id, s.sensor_type, x, y, s.value)
    for r in requests.itertuples():
        x, y = ctx.project(r.latitude, r.longitude)
        ctx.add_request(r.request_id, x, y)


SENSOR_DERIVED = {"traffic_avg", "water_pressure_avg", "water_level_sensor_avg", "domain_stress_score"}


def compare(got: dict, want, label: str, sensor_rounding: bool = False):
    """sensor_rounding=True allows for the 3-decimal rounding of sensor values inside the Kafka messages."""
    for c in FLOAT_COLS:
        a, b = got[c] if c in got else got.get(c), getattr(want, c)
        if (a is None) or (isinstance(b, float) and math.isnan(b)):
            assert (a is None) and (isinstance(b, float) and math.isnan(b)), (label, c, a, b)
        else:
            tol = 1e-3 if (sensor_rounding and c in SENSOR_DERIVED) else 1e-6 * max(1.0, abs(b))
            assert abs(a - b) <= tol, (label, c, a, b)
    for c in EXACT_COLS:
        assert got[c] == getattr(want, c), (label, c, got[c], getattr(want, c))
    tol = 0.02 if sensor_rounding else 0.011
    assert abs(got["priority_score"] - want.priority_score) <= tol, (label, got["priority_score"], want.priority_score)
    assert bool(got["is_active"]) == bool(want.is_active), (label, "is_active")


def main():
    cfg = load_config()
    requests, sensors = pd.read_csv(REQUESTS_CSV), pd.read_csv(SENSORS_CSV)
    t = time.perf_counter()
    ctx = SpatialContext.load()
    print(f"loaded {ctx.road_count:,} roads, {len(ctx.tanks)} tanks in {time.perf_counter() - t:.1f}s")

    # ---- 1. PARITY with Phase 2 ----------------------------------------------------------------
    fill_full_context(ctx, requests, sensors)
    t = time.perf_counter()
    for r in requests.itertuples():
        ev = req_event(r)
        feats = compute_request_features(ctx, ev, cfg)
        compare({**feats, **score_priority(ev, feats, cfg)}, r, r.request_id)
    per = (time.perf_counter() - t) / len(requests) * 1000
    print(f"OK  parity: all 1000 requests match Phase 2 on {len(FLOAT_COLS) + len(EXACT_COLS) + 2} columns "
          f"({per:.1f} ms per request)")

    # ---- 2. STREAM through the consumer ----------------------------------------------------------
    reset_live(ctx)
    conn = db.connect(Path(tempfile.mkdtemp()) / "test.db")
    rows = prod.build_event_rows()
    stream = [Record(0, i, prod.encode(prod.stamp(r)), int(time.time() * 1000)) for i, r in enumerate(rows)]
    dlq = []
    t = time.perf_counter()
    stats = cons.run(FakeConsumer(stream), conn, dlq.append, enrich=Enricher(ctx, cfg), idle_timeout=0,
                     poll_ms=0, log=lambda *_: None)
    took = time.perf_counter() - t
    assert stats["stored"] == 3000 and stats["error"] == 0 and not dlq, dict(stats)
    n_enriched = conn.execute("SELECT COUNT(*) FROM enriched_requests").fetchone()[0]
    assert n_enriched == 1000
    print(f"OK  streamed 3000 events in {took:.1f}s: 3000 stored, {n_enriched} requests enriched, 0 errors")

    req_id = conn.execute("SELECT event_id FROM events WHERE event_category='REQUEST' ORDER BY kafka_offset LIMIT 1").fetchone()[0]
    sen_id = conn.execute("SELECT event_id FROM events WHERE event_category='SENSOR' ORDER BY kafka_offset LIMIT 1").fetchone()[0]
    assert [x["stage"] for x in db.get_trace(conn, req_id)] == \
        ["PRODUCED", "PUBLISHED", "CONSUMED", "VALIDATED", "ENRICHED", "PRIORITISED", "STORED"]
    assert [x["stage"] for x in db.get_trace(conn, sen_id)] == ["PRODUCED", "PUBLISHED", "CONSUMED", "VALIDATED", "STORED"]
    print("OK  a request's trace has 7 stages (incl. ENRICHED and PRIORITISED); a sensor's has 5")

    live = pd.read_sql_query("SELECT * FROM enriched_requests", conn).set_index("event_id")
    full = requests.set_index("request_id")
    for c in ("nearby_request_count", "traffic_count", "water_pressure_count", "water_level_sensor_count"):
        assert (live[c] <= full.loc[live.index, c]).all(), c
    for c in ("nearest_hospital_m", "nearest_school_m", "nearest_tank_m", "nearby_road_count", "nearby_facility_count"):
        assert np.allclose(live[c], full.loc[live.index, c], rtol=1e-6), c
    first = live.index[0]
    assert live.loc[first, "nearby_request_count"] == 0 and live.loc[first, "traffic_count"] <= 1
    drift = (live["priority_score"] - full.loc[live.index, "priority_score"]).abs()
    print(f"OK  no future leakage: live sensor and request counts never exceed the full-dataset counts; "
          f"static features identical; live priority differs from Phase 2 by {drift.mean():.1f} points on average")

    # ---- 3. After the whole stream, the stored context reproduces Phase 2 ----------------------------
    ctx2 = SpatialContext.load()
    restored = ctx2.load_live(conn)
    assert restored == 3000 and len(ctx2.requests) == 1000
    for r in requests.itertuples():
        ev = req_event(r)
        feats = compute_request_features(ctx2, ev, cfg)
        compare({**feats, **score_priority(ev, feats, cfg)}, r, r.request_id, sensor_rounding=True)
    print("OK  context rebuilt from SQLite after the stream reproduces all 1000 Phase 2 scores within sensor rounding (restart-safe)")

    # ---- 4. replay changes nothing ----------------------------------------------------------------
    before = (conn.execute("SELECT COUNT(*) FROM events").fetchone()[0], n_enriched, len(ctx.requests))
    stats2 = cons.run(FakeConsumer(stream), conn, dlq.append, enrich=Enricher(ctx, cfg), idle_timeout=0,
                      poll_ms=0, log=lambda *_: None)
    after = (conn.execute("SELECT COUNT(*) FROM events").fetchone()[0],
             conn.execute("SELECT COUNT(*) FROM enriched_requests").fetchone()[0], len(ctx.requests))
    assert stats2["stored"] == 0 and stats2["duplicate"] == 3000 and before == after == (3000, 1000, 1000), (stats2, before, after)
    print("OK  replaying all 3000 events adds no events, no enriched rows and no duplicate context points")

    recent = db.recent_events(conn, 20)
    assert any(r["priority_score"] is not None for r in recent) and any(r["priority_score"] is None for r in recent)
    cats = conn.execute("SELECT priority_category, COUNT(*) n FROM enriched_requests GROUP BY 1 ORDER BY 2 DESC").fetchall()
    print("OK  recent-events query returns priority scores for requests (sensors have none)")
    print("    live priority categories:", {r[0]: r[1] for r in cats},
          "| avg enrich", round(conn.execute("SELECT AVG(enrich_ms) FROM enriched_requests").fetchone()[0], 2), "ms")
    print("\nAll enrichment checks passed.")


if __name__ == "__main__":
    main()