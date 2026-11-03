"""
SQLite storage and monitoring tables.

  events           every VALID event (primary key event_id, so replays never create duplicates)
  rejected_events  every message that failed validation or processing (unique per Kafka partition + offset)
  event_trace      one row per pipeline stage per event, with the real timestamp of that stage
  component_status heartbeat of each running component (producer, consumer, later the agent worker)
  control_flags    small key/value switches written by the dashboard and read by workers (e.g. pause)

Command line:
    python -m backend.database.db                  # counts, latency and the most recent messages
    python -m backend.database.db --trace REQ_00001
    python -m backend.database.db --reset          # wipe all data (asks for confirmation)
"""
import argparse
import json
import sqlite3
from datetime import datetime, timezone

from backend.config import DB_PATH
from backend.database.agent_schema import AGENT_SCHEMA, AGENT_TABLES

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id           TEXT PRIMARY KEY,
    event_category     TEXT NOT NULL,
    event_type         TEXT NOT NULL,
    latitude           REAL NOT NULL,
    longitude          REAL NOT NULL,
    severity           INTEGER,
    value              REAL,
    status             TEXT,
    description        TEXT,
    event_time         TEXT NOT NULL,      -- when the producer created the event (UTC)
    original_timestamp TEXT,               -- timestamp in the Phase 2 dataset
    source             TEXT,
    data_source        TEXT,               -- 'synthetic' for everything except real OSM geography
    kafka_partition    INTEGER,
    kafka_offset       INTEGER,
    processed_at       TEXT NOT NULL,      -- when the consumer stored it (UTC)
    latency_ms         REAL,               -- end to end: event_time -> stored
    process_ms         REAL                -- inside the consumer: consumed -> stored
);
CREATE INDEX IF NOT EXISTS idx_events_category ON events(event_category);
CREATE INDEX IF NOT EXISTS idx_events_type     ON events(event_type);
CREATE INDEX IF NOT EXISTS idx_events_time     ON events(event_time);
CREATE INDEX IF NOT EXISTS idx_events_proc     ON events(processed_at);

CREATE TABLE IF NOT EXISTS rejected_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    INTEGER NOT NULL,
    kind            TEXT NOT NULL,         -- validation_error | processing_error
    event_id        TEXT,                  -- only if it could be read from the payload
    reason          TEXT NOT NULL,
    raw_payload     TEXT,
    consumed_at     TEXT NOT NULL,
    UNIQUE (kafka_partition, kafka_offset)
);

CREATE TABLE IF NOT EXISTS enriched_requests (
    event_id                  TEXT PRIMARY KEY,   -- same id as in events
    nearest_hospital_m        REAL,
    nearest_school_m          REAL,
    nearest_tank_m            REAL,
    nearby_road_count         INTEGER,
    nearby_facility_count     INTEGER,
    nearby_request_count      INTEGER,
    nearest_tank_id           TEXT,
    nearest_tank_utilization  REAL,
    nearest_tank_capacity     INTEGER,
    nearest_tank_stress_score REAL,
    nearest_tank_stress_level TEXT,
    nearest_tank_status       TEXT,
    traffic_avg               REAL,               -- NULL = no sensor reading within 500 m so far
    traffic_count             INTEGER,
    water_pressure_avg        REAL,
    water_pressure_count      INTEGER,
    water_level_sensor_avg    REAL,
    water_level_sensor_count  INTEGER,
    domain                    TEXT,
    request_class             TEXT,
    is_active                 INTEGER,
    severity_score            REAL,
    facility_impact_score     REAL,
    complaint_density_score   REAL,
    domain_stress_score       REAL,
    priority_score            REAL,
    priority_category         TEXT,
    enrich_ms                 REAL,               -- time spent on the geospatial features
    priority_ms               REAL,               -- time spent on the priority score
    computed_at               TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_enriched_priority ON enriched_requests(priority_score);

CREATE TABLE IF NOT EXISTS event_trace (
    trace_key TEXT NOT NULL,               -- event_id, or 'offset:<partition>:<offset>' for rejected messages
    stage     TEXT NOT NULL,
    ts        TEXT NOT NULL,
    detail    TEXT,
    PRIMARY KEY (trace_key, stage)
);

CREATE TABLE IF NOT EXISTS component_status (
    name       TEXT PRIMARY KEY,
    state      TEXT NOT NULL,
    detail     TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS control_flags (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

DATA_TABLES = ["events", "rejected_events", "event_trace", "enriched_requests"] + AGENT_TABLES

ENRICHED_COLUMNS = [
    "nearest_hospital_m", "nearest_school_m", "nearest_tank_m", "nearby_road_count", "nearby_facility_count",
    "nearby_request_count", "nearest_tank_id", "nearest_tank_utilization", "nearest_tank_capacity",
    "nearest_tank_stress_score", "nearest_tank_stress_level", "nearest_tank_status", "traffic_avg", "traffic_count",
    "water_pressure_avg", "water_pressure_count", "water_level_sensor_avg", "water_level_sensor_count", "domain",
    "request_class", "is_active", "severity_score", "facility_impact_score", "complaint_density_score",
    "domain_stress_score", "priority_score", "priority_category", "enrich_ms", "priority_ms"]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def connect(path=None) -> sqlite3.Connection:
    path = path or DB_PATH
    if str(path) != ":memory:":
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")      # lets the dashboard read while the consumer writes
    conn.execute("PRAGMA busy_timeout=5000")
    conn.executescript(SCHEMA + AGENT_SCHEMA)
    conn.commit()
    return conn


# ---------------------------------------------------------------- events
def insert_event(conn, event: dict, partition: int, offset: int, processed_at: str,
                 latency_ms: float, process_ms: float) -> bool:
    """True if a new row was stored, False if this event_id already existed (a replay)."""
    cur = conn.execute(
        """INSERT OR IGNORE INTO events
           (event_id, event_category, event_type, latitude, longitude, severity, value, status, description,
            event_time, original_timestamp, source, data_source, kafka_partition, kafka_offset,
            processed_at, latency_ms, process_ms)
           VALUES (:event_id, :event_category, :event_type, :latitude, :longitude, :severity, :value, :status,
                   :description, :event_time, :original_timestamp, :source, :data_source,
                   :kafka_partition, :kafka_offset, :processed_at, :latency_ms, :process_ms)""",
        {**event, "kafka_partition": partition, "kafka_offset": offset, "processed_at": processed_at,
         "latency_ms": round(latency_ms, 2), "process_ms": round(process_ms, 3)})
    return cur.rowcount == 1


def insert_rejected(conn, partition: int, offset: int, kind: str, event_id, reason: str,
                    raw_payload: str, consumed_at: str) -> bool:
    cur = conn.execute(
        """INSERT OR IGNORE INTO rejected_events
           (kafka_partition, kafka_offset, kind, event_id, reason, raw_payload, consumed_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (partition, offset, kind, event_id, reason, raw_payload, consumed_at))
    return cur.rowcount == 1

def insert_enriched(conn, event_id: str, feats: dict) -> bool:
    """Store the geospatial features and priority of one request. Replays are ignored (primary key)."""
    cols = ["event_id"] + ENRICHED_COLUMNS + ["computed_at"]
    values = [event_id] + [feats.get(c) for c in ENRICHED_COLUMNS] + [now_iso()]
    cur = conn.execute(f"INSERT OR IGNORE INTO enriched_requests ({', '.join(cols)}) "
                       f"VALUES ({', '.join('?' * len(cols))})", values)
    return cur.rowcount == 1

# ---------------------------------------------------------------- trace
def add_trace(conn, trace_key: str, stage: str, ts: str, detail: str | None = None):
    conn.execute("INSERT OR IGNORE INTO event_trace (trace_key, stage, ts, detail) VALUES (?, ?, ?, ?)",
                 (trace_key, stage, ts, detail))


def get_trace(conn, trace_key: str) -> list[dict]:
    """Stages in the order they happened (rows are inserted in pipeline order)."""
    rows = conn.execute("SELECT stage, ts, detail FROM event_trace WHERE trace_key = ? ORDER BY rowid",
                        (trace_key,)).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------- component status and control flags
def set_component_status(conn, name: str, state: str, detail: dict | None = None):
    """Upsert a heartbeat row and commit. Call it BETWEEN batches, never inside an open transaction."""
    conn.execute(
        """INSERT INTO component_status (name, state, detail, updated_at) VALUES (?, ?, ?, ?)
           ON CONFLICT(name) DO UPDATE SET state=excluded.state, detail=excluded.detail, updated_at=excluded.updated_at""",
        (name, state, json.dumps(detail or {}), now_iso()))
    conn.commit()


def get_component_status(conn, name: str | None = None):
    rows = conn.execute("SELECT name, state, detail, updated_at FROM component_status"
                        + (" WHERE name = ?" if name else " ORDER BY name"), (name,) if name else ()).fetchall()
    out = [{"name": r["name"], "state": r["state"], "detail": json.loads(r["detail"] or "{}"),
            "updated_at": r["updated_at"]} for r in rows]
    return (out[0] if out else None) if name else out


def set_flag(conn, key: str, value: str):
    conn.execute(
        """INSERT INTO control_flags (key, value, updated_at) VALUES (?, ?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
        (key, value, now_iso()))
    conn.commit()


def get_flag(conn, key: str, default: str = "0") -> str:
    row = conn.execute("SELECT value FROM control_flags WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


# ---------------------------------------------------------------- queries used by the dashboard API
def recent_events(conn, limit: int = 50) -> list[dict]:
    """Newest first. Valid and rejected messages together, each with its processing status and priority."""
    rows = conn.execute(
        """SELECT e.event_id AS trace_key, e.event_id AS id, e.event_category, e.event_type, e.severity, e.value,
                  e.latitude, e.longitude, e.data_source, 'stored' AS status, NULL AS reason,
                  e.event_time, e.processed_at AS ts, e.latency_ms, e.kafka_offset,
                  r.priority_score, r.priority_category
           FROM events e LEFT JOIN enriched_requests r ON r.event_id = e.event_id
           UNION ALL
           SELECT 'offset:' || kafka_partition || ':' || kafka_offset,
                  COALESCE(event_id, 'offset:' || kafka_partition || ':' || kafka_offset),
                  NULL, NULL, NULL, NULL, NULL, NULL, NULL, kind, reason, NULL, consumed_at, NULL, kafka_offset,
                  NULL, NULL
           FROM rejected_events
           ORDER BY ts DESC LIMIT ?""", (limit,)).fetchall()
    return [dict(r) for r in rows]


def summary(conn) -> dict:
    q = lambda sql, *a: conn.execute(sql, a).fetchall()
    lat = q("SELECT AVG(latency_ms) AS avg, MAX(latency_ms) AS max, AVG(process_ms) AS pavg FROM events")[0]
    lats = [r["latency_ms"] for r in q("SELECT latency_ms FROM events WHERE latency_ms IS NOT NULL ORDER BY latency_ms")]
    p95 = lats[int(0.95 * (len(lats) - 1))] if lats else None
    rej = {r["kind"]: r["n"] for r in q("SELECT kind, COUNT(*) AS n FROM rejected_events GROUP BY 1")}
    return {
        "events_total": q("SELECT COUNT(*) AS n FROM events")[0]["n"],
        "by_category": {r["event_category"]: r["n"] for r in q("SELECT event_category, COUNT(*) AS n FROM events GROUP BY 1")},
        "by_type": {r["event_type"]: r["n"] for r in q("SELECT event_type, COUNT(*) AS n FROM events GROUP BY 1 ORDER BY 2 DESC")},
        "rejected": rej, "rejected_total": sum(rej.values()),
        "latency_ms": {"avg": round(lat["avg"], 1) if lat["avg"] is not None else None, "p95": p95, "max": lat["max"]},
        "process_ms_avg": round(lat["pavg"], 3) if lat["pavg"] is not None else None,
    }


def reset(conn):
    for t in DATA_TABLES:
        conn.execute(f"DELETE FROM {t}")
    conn.execute("DELETE FROM component_status")
    conn.execute("DELETE FROM control_flags")
    conn.commit()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--trace", metavar="EVENT_ID")
    ap.add_argument("--reset", action="store_true")
    args = ap.parse_args()
    c = connect()
    if args.reset:
        if input(f"Delete ALL data in {DB_PATH}? type yes: ").strip().lower() == "yes":
            reset(c); print("Database reset.")
    elif args.trace:
        for t in get_trace(c, args.trace):
            print(f"{t['ts']}  {t['stage']:<10} {t['detail'] or ''}")
    else:
        print(f"Database: {DB_PATH}")
        print(json.dumps(summary(c), indent=2))
        print("\nMost recent messages:")
        for r in recent_events(c, 8):
            print(f"  {r['ts']}  {r['id']:<14} {r['event_type'] or '-':<15} {r['status']:<17} {r['reason'] or ''}")