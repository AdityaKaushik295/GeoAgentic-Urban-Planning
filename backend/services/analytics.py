"""
Read-only analytics over SQLite and the Kafka broker, used by the API.

Rule: every number comes from the database or the broker. If something cannot be measured it is returned
as None (and, for the broker, `{"available": false, "reason": ...}`) - never a guess.
"""
import csv
import json
from datetime import datetime, timedelta, timezone

from backend.config import HIGH_SEVERITY, OFFLINE_AFTER_S, TANKS_CSV
from backend.database import agent_store, db

PIPELINE_COMPONENTS = ("producer", "consumer", "agent_worker")
AGENT_PAUSE_FLAG = "agent_worker_paused"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _cutoff(seconds: float, now: datetime | None = None) -> str:
    return db.iso((now or _now()) - timedelta(seconds=seconds))


def percentile(sorted_values: list[float], q: float):
    if not sorted_values:
        return None
    return sorted_values[int(q * (len(sorted_values) - 1))]


# ------------------------------------------------------------------ components / health
def effective_state(row: dict, now: datetime | None = None) -> str:
    """A component with no recent heartbeat is 'offline', whatever its last state was."""
    if row["state"] in {"stopped", "finished"}:
        return row["state"]
    age = ((now or _now()) - datetime.fromisoformat(row["updated_at"])).total_seconds()
    return "offline" if age > OFFLINE_AFTER_S else row["state"]


def components(conn, now=None) -> dict:
    rows = {r["name"]: r for r in db.get_component_status(conn)}
    out = {}
    for name in PIPELINE_COMPONENTS:
        r = rows.get(name)
        if r is None:
            out[name] = {"state": "not_started", "detail": {}, "updated_at": None}
        else:
            out[name] = {"state": effective_state(r, now), "detail": r["detail"], "updated_at": r["updated_at"]}
    return out


# ------------------------------------------------------------------ stream metrics
def throughput(conn, window_s: float, now=None):
    """Events stored per second over the last `window_s` seconds (None if nothing was ever stored)."""
    if conn.execute("SELECT 1 FROM events LIMIT 1").fetchone() is None:
        return None
    n = conn.execute("SELECT COUNT(*) FROM events WHERE processed_at >= ?", (_cutoff(window_s, now),)).fetchone()[0]
    return round(n / window_s, 2)


def latency_stats(conn) -> dict:
    lats = [r[0] for r in conn.execute(
        "SELECT latency_ms FROM events WHERE latency_ms IS NOT NULL ORDER BY latency_ms")]
    if not lats:
        return {"avg": None, "p50": None, "p95": None, "max": None, "samples": 0}
    return {"avg": round(sum(lats) / len(lats), 1), "p50": percentile(lats, 0.5), "p95": percentile(lats, 0.95),
            "max": lats[-1], "samples": len(lats)}


_kafka_cache: dict = {}      # id(reader_factory) -> (monotonic time, result)
KAFKA_OK_TTL_S, KAFKA_DOWN_TTL_S = 1.0, 5.0


def kafka_section(reader_factory) -> dict:
    """Offsets read from the broker (cached for ~1 s, or 5 s while it is unreachable so polling never piles up)."""
    if reader_factory is None:
        return {"available": False, "reason": "Kafka reader not configured"}
    import time
    hit = _kafka_cache.get(id(reader_factory))
    if hit and time.monotonic() - hit[0] < (KAFKA_OK_TTL_S if hit[1]["available"] else KAFKA_DOWN_TTL_S):
        return hit[1]
    result = _read_kafka(reader_factory)
    _kafka_cache[id(reader_factory)] = (time.monotonic(), result)
    return result


def _read_kafka(reader_factory) -> dict:
    """Returns available=False with the reason if Kafka cannot be reached."""
    reader = None
    try:
        from backend.streaming.kafka_metrics import get_metrics
        reader = reader_factory()
        m = get_metrics(reader)
        return {"available": True, **m}
    except Exception as exc:
        return {"available": False, "reason": f"{type(exc).__name__}: {exc}"}
    finally:
        if reader is not None:
            try:
                reader.close(autocommit=False)
            except Exception:
                pass


def stream_metrics(conn, reader_factory=None, now=None) -> dict:
    comps = components(conn, now)
    prod = comps["producer"]["detail"]
    kafka = kafka_section(reader_factory)
    events_total = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    rejected = {r["kind"]: r["n"] for r in conn.execute("SELECT kind, COUNT(*) n FROM rejected_events GROUP BY 1")}
    pc = conn.execute("SELECT AVG(process_ms) a FROM events").fetchone()["a"]
    stage_rows = conn.execute("SELECT stage, COUNT(*) n FROM event_trace GROUP BY 1").fetchall()
    return {
        "produced": (prod.get("sent", 0) + prod.get("malformed_sent", 0)) if prod else None,
        "produced_acked": prod.get("acked") if prod else None,
        "producer_failed": prod.get("failed") if prod else None,
        "consumed": events_total + sum(rejected.values()),
        "processed": events_total,
        "failures": rejected.get("processing_error", 0),
        "rejected": rejected.get("validation_error", 0),
        "dlq_size": (kafka["dlq"]["messages"] if kafka.get("available") and kafka.get("dlq") else None),
        "dlq_rows_in_db": sum(rejected.values()),
        "throughput_eps": {"last_10s": throughput(conn, 10, now), "last_60s": throughput(conn, 60, now)},
        "latency_ms": latency_stats(conn),
        "process_ms_avg": round(pc, 3) if pc is not None else None,
        "lag": (kafka["events"]["lag"] if kafka.get("available") and kafka.get("events") else None),
        "lag_per_partition": ([{"partition": p["partition"], "lag": p["lag"]} for p in kafka["events"]["partitions"]]
                              if kafka.get("available") and kafka.get("events") else None),
        "kafka": kafka,
        "stage_counts": {r["stage"]: r["n"] for r in stage_rows},
        "consumer_paused": db.get_flag(conn, "consumer_paused") == "1",
        "agent_worker_paused": db.get_flag(conn, AGENT_PAUSE_FLAG) == "1",
        "components": comps,
        "data_source_note": "All events are synthetic (data_source='synthetic').",
    }


def record_lag_sample(conn, lag, ts=None):
    """Called by the API's sampler so the UI can plot lag growing and draining. Stored in control_flags-like table."""
    conn.execute("CREATE TABLE IF NOT EXISTS lag_samples (ts TEXT PRIMARY KEY, lag INTEGER, stored INTEGER)")
    stored = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    conn.execute("INSERT OR REPLACE INTO lag_samples (ts, lag, stored) VALUES (?, ?, ?)",
                 (ts or db.now_iso(), lag, stored))
    conn.execute("DELETE FROM lag_samples WHERE ts < ?", (_cutoff(1800),))
    conn.commit()


def lag_history(conn, limit=300) -> list[dict]:
    conn.execute("CREATE TABLE IF NOT EXISTS lag_samples (ts TEXT PRIMARY KEY, lag INTEGER, stored INTEGER)")
    rows = conn.execute("SELECT ts, lag, stored FROM lag_samples ORDER BY ts DESC LIMIT ?", (limit,)).fetchall()
    return [dict(r) for r in reversed(rows)]


def event_trace(conn, event_id: str) -> dict | None:
    trace = db.get_trace(conn, event_id)
    if not trace:
        return None
    t0 = datetime.fromisoformat(trace[0]["ts"])
    prev = t0
    for t in trace:
        cur = datetime.fromisoformat(t["ts"])
        t["since_start_ms"] = round((cur - t0).total_seconds() * 1000, 1)
        t["since_previous_ms"] = round((cur - prev).total_seconds() * 1000, 1)
        prev = cur
    return {"event_id": event_id, "stages": trace,
            "total_ms": trace[-1]["since_start_ms"]}


# ------------------------------------------------------------------ operations summary
def ops_summary(conn, bucket_s: int = 60, buckets: int = 30) -> dict:
    by_type = {r["event_type"]: r["n"] for r in conn.execute(
        "SELECT event_type, COUNT(*) n FROM events GROUP BY 1 ORDER BY 2 DESC")}
    by_cat = {r["event_category"]: r["n"] for r in conn.execute(
        "SELECT event_category, COUNT(*) n FROM events GROUP BY 1")}
    high_sev = conn.execute("SELECT COUNT(*) FROM events WHERE severity >= ?", (HIGH_SEVERITY,)).fetchone()[0]
    by_pri = {r["priority_category"]: r["n"] for r in conn.execute(
        "SELECT priority_category, COUNT(*) n FROM enriched_requests GROUP BY 1")}
    by_status = {r["status"]: r["n"] for r in conn.execute(
        "SELECT status, COUNT(*) n FROM events WHERE event_category='REQUEST' GROUP BY 1")}
    sev_hist = {str(r["severity"]): r["n"] for r in conn.execute(
        "SELECT severity, COUNT(*) n FROM events WHERE severity IS NOT NULL GROUP BY 1 ORDER BY 1")}
    # events over time: bucket by processing time (real time the pipeline handled them)
    rows = conn.execute("SELECT processed_at FROM events ORDER BY processed_at").fetchall()
    series = []
    if rows:
        times = [datetime.fromisoformat(r[0]) for r in rows]
        end = times[-1]
        start = end - timedelta(seconds=bucket_s * buckets)
        counts = {}
        for t in times:
            if t >= start:
                counts[int((t - start).total_seconds() // bucket_s)] = counts.get(int((t - start).total_seconds() // bucket_s), 0) + 1
        series = [{"t": db.iso(start + timedelta(seconds=i * bucket_s)), "count": counts.get(i, 0)}
                  for i in range(buckets + 1)]
    # geographic distribution on a ~1.1 km grid (0.01 degrees)
    grid = {}
    for r in conn.execute("SELECT latitude, longitude, event_category FROM events"):
        key = (round(r["latitude"], 2), round(r["longitude"], 2))
        cell = grid.setdefault(key, {"lat": key[0], "lon": key[1], "requests": 0, "sensors": 0})
        cell["requests" if r["event_category"] == "REQUEST" else "sensors"] += 1
    return {"total": sum(by_cat.values()), "by_category": by_cat, "by_type": by_type,
            "high_severity": {"threshold": HIGH_SEVERITY, "count": high_sev},
            "by_priority": by_pri, "request_status": by_status, "severity_histogram": sev_hist,
            "events_over_time": {"bucket_seconds": bucket_s, "series": series},
            "geo_grid": sorted(grid.values(), key=lambda c: -(c["requests"] + c["sensors"])),
            "latency_ms": latency_stats(conn),
            "agent_jobs": agent_store.job_counts(conn)}


def high_priority(conn, limit=20) -> list[dict]:
    rows = conn.execute(
        """SELECT e.event_id, e.event_type, e.severity, e.status, e.latitude, e.longitude, r.priority_score,
                  r.priority_category, o.status AS agent_status
           FROM events e JOIN enriched_requests r ON r.event_id = e.event_id
           LEFT JOIN orchestrations o ON o.event_id = e.event_id
           WHERE r.priority_category = 'High' ORDER BY r.priority_score DESC LIMIT ?""", (limit,)).fetchall()
    return [dict(r) for r in rows]


# ------------------------------------------------------------------ map
def _tanks():
    try:
        with open(TANKS_CSV, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except FileNotFoundError:
        return []


def _num(x):
    try:
        return None if x in (None, "") else float(x)
    except ValueError:
        return None


def map_geojson(conn, include_sensors=True) -> dict:
    feats = []
    for r in conn.execute(
            """SELECT e.event_id, e.event_type, e.severity, e.status, e.latitude, e.longitude, e.data_source,
                      r.priority_score, r.priority_category, o.status AS agent_status
               FROM events e LEFT JOIN enriched_requests r ON r.event_id = e.event_id
               LEFT JOIN orchestrations o ON o.event_id = e.event_id WHERE e.event_category = 'REQUEST'"""):
        feats.append({"type": "Feature", "geometry": {"type": "Point", "coordinates": [r["longitude"], r["latitude"]]},
                      "properties": {"layer": "request", **{k: r[k] for k in r.keys() if k not in ("latitude", "longitude")}}})
    for t in _tanks():
        feats.append({"type": "Feature",
                      "geometry": {"type": "Point", "coordinates": [float(t["longitude"]), float(t["latitude"])]},
                      "properties": {"layer": "tank", "tank_id": t["tank_id"], "stress_score": _num(t["stress_score"]),
                                     "stress_level": t["stress_level"], "utilization_percent": _num(t["utilization_percent"]),
                                     "status": t["status"], "data_source": t.get("data_source", "synthetic")}})
    if include_sensors:
        for r in conn.execute(
                """SELECT event_id, event_type, value, latitude, longitude, data_source FROM events
                   WHERE event_category = 'SENSOR' ORDER BY processed_at DESC LIMIT 500"""):
            feats.append({"type": "Feature", "geometry": {"type": "Point", "coordinates": [r["longitude"], r["latitude"]]},
                          "properties": {"layer": "sensor", "event_id": r["event_id"], "sensor_type": r["event_type"],
                                         "value": r["value"], "data_source": r["data_source"]}})
    return {"type": "FeatureCollection", "features": feats,
            "note": "Roads and facilities are real (OpenStreetMap); tanks, requests and sensors are synthetic."}


def request_detail(conn, event_id: str) -> dict | None:
    row = conn.execute("""SELECT e.*, r.* FROM events e LEFT JOIN enriched_requests r ON r.event_id = e.event_id
                          WHERE e.event_id = ?""", (event_id,)).fetchone()
    if row is None:
        return None
    d = dict(row)
    breakdown = None
    if d.get("priority_score") is not None:
        breakdown = [{"component": "severity", "weight": 0.35, "score": d["severity_score"]},
                     {"component": "domain_stress", "weight": 0.25, "score": d["domain_stress_score"]},
                     {"component": "facility_impact", "weight": 0.20, "score": d["facility_impact_score"]},
                     {"component": "complaint_density", "weight": 0.20, "score": d["complaint_density_score"]}]
    return {"event": d, "priority_breakdown": breakdown,
            "agent": agent_store.get_orchestration(conn, event_id)}


# ------------------------------------------------------------------ agents
def orchestration_list(conn, limit=30) -> dict:
    rows = agent_store.list_orchestrations(conn, limit)
    for r in rows:
        r["agents"] = r["agents"].split(",") if r["agents"] else []
    return {"jobs": agent_store.job_counts(conn), "orchestrations": rows}


def reasoning_mix(conn) -> dict:
    return {r["reasoning"] or "none": r["n"] for r in conn.execute(
        "SELECT reasoning, COUNT(*) n FROM agent_runs GROUP BY 1")}
