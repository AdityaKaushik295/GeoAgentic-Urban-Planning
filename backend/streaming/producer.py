"""
Kafka producer: replays the Phase 2 request and sensor datasets as a live event stream.

Usage (run from the project root):
    python -m backend.streaming.producer --dry-run              # print 5 events, send nothing
    python -m backend.streaming.producer --rate 5 --limit 200   # send 200 events at 5/sec
    python -m backend.streaming.producer --rate 10 --bad-every 25   # also inject malformed events

While running it writes a heartbeat row ("producer") to SQLite so the dashboard can show its state.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd

from backend.config import HEARTBEAT_INTERVAL_S, KAFKA_BOOTSTRAP, REQUESTS_CSV, SENSORS_CSV, TOPIC_EVENTS
from backend.database import db

SOURCE_REQUESTS = "synthetic_request_generator"
SOURCE_SENSORS = "synthetic_sensor_generator"


def now_iso() -> str:
    """Current time in UTC, millisecond precision. This is the *event time* of the live stream."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _clean(value):
    """Turn pandas NaN into None so it becomes JSON null."""
    return None if pd.isna(value) else value


def build_event_rows() -> list[dict]:
    """
    Read the two datasets and return ONE chronologically interleaved list of lean raw events.
    The timestamp field is filled in later, at send time.
    Enriched Phase 2 columns are NOT sent: the consumer recomputes them from the stream.
    """
    requests = pd.read_csv(REQUESTS_CSV).sort_values("timestamp").reset_index(drop=True)
    sensors = pd.read_csv(SENSORS_CSV).sort_values("timestamp").reset_index(drop=True)

    rows = []
    for i, r in requests.iterrows():
        rows.append({
            "_pos": (i + 0.5) / len(requests),
            "event_id": r["request_id"],
            "event_category": "REQUEST",
            "event_type": r["request_type"],
            "latitude": float(r["latitude"]),
            "longitude": float(r["longitude"]),
            "severity": int(r["severity"]),
            "value": None,
            "status": r["status"],
            "description": _clean(r["description"]),
            "original_timestamp": r["timestamp"],
            "source": SOURCE_REQUESTS,
            "data_source": r["data_source"],
        })
    for j, s in sensors.iterrows():
        rows.append({
            "_pos": (j + 0.5) / len(sensors),
            "event_id": s["event_id"],
            "event_category": "SENSOR",
            "event_type": s["sensor_type"],
            "latitude": float(s["latitude"]),
            "longitude": float(s["longitude"]),
            "severity": None,
            "value": round(float(s["value"]), 3),
            "status": None,
            "description": None,
            "original_timestamp": s["timestamp"],
            "source": SOURCE_SENSORS,
            "data_source": s["data_source"],
        })

    # Each dataset has its own time range (Sep vs Oct), so we interleave by relative position:
    # with 1000 requests and 2000 sensors the stream carries about 1 request per 2 sensor readings.
    rows.sort(key=lambda e: e["_pos"])
    for e in rows:
        del e["_pos"]
    return rows


def stamp(event: dict) -> dict:
    """Return a copy of the event with a fresh live timestamp, in a stable field order."""
    out = {"event_id": event["event_id"], "event_category": event["event_category"],
           "event_type": event["event_type"], "latitude": event["latitude"],
           "longitude": event["longitude"], "severity": event["severity"], "value": event["value"],
           "status": event["status"], "description": event["description"],
           "timestamp": now_iso()}
    out["original_timestamp"] = event["original_timestamp"]
    out["source"] = event["source"]
    out["data_source"] = event["data_source"]
    return out


BAD_KINDS = ["invalid_json", "missing_latitude", "severity_out_of_range", "swapped_coordinates", "unknown_event_type"]


def make_bad_message(counter: int, template: dict) -> tuple[str, bytes]:
    """Build a deliberately malformed message (for demonstrating the dead-letter queue)."""
    kind = BAD_KINDS[counter % len(BAD_KINDS)]
    event = stamp(template)
    event["event_id"] = f"BAD_{counter:04d}"
    if kind == "invalid_json":
        return kind, b'{"event_id": "BAD", "latitude": 12.9, '          # truncated JSON
    if kind == "missing_latitude":
        del event["latitude"]
    elif kind == "severity_out_of_range":
        event["event_category"], event["event_type"] = "REQUEST", "ROAD_DAMAGE"
        event["severity"], event["value"] = 15, None
    elif kind == "swapped_coordinates":
        event["latitude"], event["longitude"] = event["longitude"], event["latitude"]
    elif kind == "unknown_event_type":
        event["event_type"] = "ALIEN_INVASION"
    return kind, json.dumps(event).encode("utf-8")


def encode(event: dict) -> bytes:
    return json.dumps(event).encode("utf-8")


def create_producer():
    from kafka import KafkaProducer  # imported here so --dry-run works without a broker
    return KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all", retries=5, linger_ms=5)


def run(rate: float, limit: int | None, dry_run: bool, bad_every: int, producer=None, conn=None) -> dict:
    rows = build_event_rows()
    if dry_run and limit is None:
        limit = 5
    if limit is not None:
        rows = rows[:limit]

    stats = {"sent": 0, "bad_sent": 0, "acked": 0, "errors": 0, "last_error": None}
    owns_conn = False
    if not dry_run and producer is None:
        producer = create_producer()
        if conn is None:                       # real run: write heartbeats to the real database
            conn, owns_conn = db.connect(), True

    started = time.perf_counter()
    started_at = db.now_iso()
    last_beat = -1e9
    last_id = None

    def on_ack(_metadata):                     # called when the broker confirms a message
        stats["acked"] += 1

    def on_error(exc):
        stats["errors"] += 1
        stats["last_error"] = str(exc)
        print(f"  DELIVERY ERROR: {exc}", file=sys.stderr)

    def beat(state: str, force: bool = False):
        nonlocal last_beat
        if conn is None or dry_run:
            return
        now = time.perf_counter()
        if not force and now - last_beat < HEARTBEAT_INTERVAL_S:
            return
        last_beat = now
        elapsed = now - started
        db.set_component_status(conn, "producer", state, {
            "planned": len(rows), "sent": stats["sent"], "malformed_sent": stats["bad_sent"],
            "acked": stats["acked"], "failed": stats["errors"], "last_error": stats["last_error"],
            "target_rate": rate, "achieved_rate": round((stats["sent"] + stats["bad_sent"]) / elapsed, 2) if elapsed else 0,
            "last_event_id": last_id, "started_at": started_at, "pid": os.getpid()})

    print(f"{'DRY RUN: ' if dry_run else ''}streaming {len(rows)} events to '{TOPIC_EVENTS}' at {rate}/sec "
          f"(broker {KAFKA_BOOTSTRAP}). Ctrl+C to stop.")
    state = "finished"
    try:
        beat("running", force=True)
        for n, template in enumerate(rows, start=1):
            event = stamp(template)
            last_id = event["event_id"]
            if dry_run:
                print(json.dumps(event, indent=2))
            else:
                producer.send(TOPIC_EVENTS, key=event["event_id"].encode(), value=encode(event)) \
                    .add_callback(on_ack).add_errback(on_error)
            stats["sent"] += 1
            detail = event["severity"] if event["severity"] is not None else event["value"]
            print(f"[{n:>5}] {event['event_id']:<13} {event['event_type']:<15} "
                  f"({event['latitude']:.4f}, {event['longitude']:.4f}) {detail}")

            if bad_every and n % bad_every == 0:
                kind, payload = make_bad_message(stats["bad_sent"], template)
                if not dry_run:
                    producer.send(TOPIC_EVENTS, value=payload).add_callback(on_ack).add_errback(on_error)
                stats["bad_sent"] += 1
                print(f"        ^ injected malformed message: {kind}")

            beat("running")
            if not dry_run and rate > 0:
                time.sleep(1.0 / rate)
    except KeyboardInterrupt:
        print("\nStopped by user.")
        state = "stopped"
    except Exception as exc:
        stats["last_error"] = f"{type(exc).__name__}: {exc}"
        state = "error"
        raise
    finally:
        if producer is not None:
            producer.flush()                   # waits until every message is confirmed (acked)
            producer.close()
        beat(state, force=True)
        if owns_conn:
            conn.close()

    elapsed = time.perf_counter() - started
    stats["elapsed_s"] = round(elapsed, 2)
    stats["achieved_rate"] = round((stats["sent"] + stats["bad_sent"]) / elapsed, 2) if elapsed else 0
    print(f"\nDone. valid events: {stats['sent']} | malformed injected: {stats['bad_sent']} | "
          f"confirmed by broker: {stats['acked']} | errors: {stats['errors']} | "
          f"{stats['elapsed_s']}s ({stats['achieved_rate']}/sec)")
    return stats


def main():
    p = argparse.ArgumentParser(description="Replay urban data as a live Kafka event stream.")
    p.add_argument("--rate", type=float, default=5.0, help="events per second (default 5)")
    p.add_argument("--limit", type=int, default=None, help="stop after N valid events (default: all 3000)")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending (default limit 5)")
    p.add_argument("--bad-every", type=int, default=0, help="inject a malformed message after every N valid events")
    args = p.parse_args()
    run(args.rate, args.limit, args.dry_run, args.bad_every)


if __name__ == "__main__":
    main()