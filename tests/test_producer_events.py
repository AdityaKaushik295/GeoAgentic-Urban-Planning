"""
Checks the producer's event building and heartbeat WITHOUT needing Kafka.
Run from the project root:   python -m tests.test_producer_events
"""
import contextlib
import io
import json
import tempfile
from datetime import datetime
from pathlib import Path

from backend.database import db
from backend.streaming import producer as prod

REQUIRED = ["event_id", "event_category", "event_type", "latitude", "longitude", "severity",
            "value", "status", "description", "timestamp", "original_timestamp", "source", "data_source"]


class FakeFuture:
    """Behaves like kafka-python's future: the broker 'confirms' immediately."""
    def add_callback(self, fn):
        fn(None); return self

    def add_errback(self, fn):
        return self


class FakeProducer:
    """Stands in for KafkaProducer so we can inspect exactly what would be sent."""
    def __init__(self):
        self.messages = []

    def send(self, topic, key=None, value=None):
        self.messages.append((topic, key, value))
        return FakeFuture()

    def flush(self): pass
    def close(self): pass


def main():
    rows = prod.build_event_rows()
    assert len(rows) == 3000, f"expected 3000 events, got {len(rows)}"
    ids = [r["event_id"] for r in rows]
    assert len(set(ids)) == 3000, "duplicate event ids"
    cats = {c: sum(r["event_category"] == c for r in rows) for c in ("REQUEST", "SENSOR")}
    assert cats == {"REQUEST": 1000, "SENSOR": 2000}, cats
    assert {r["event_category"] for r in rows[:30]} == {"REQUEST", "SENSOR"}, "stream is not interleaved"
    print("OK  3000 unique events, 1000 requests + 2000 sensors, interleaved")

    for r in rows:
        assert 12.5 < r["latitude"] < 13.5 and 77.2 < r["longitude"] < 78.0, r["event_id"]
        if r["event_category"] == "REQUEST":
            assert 1 <= r["severity"] <= 10 and r["value"] is None
        else:
            assert r["severity"] is None and 0 <= r["value"] <= 100
        assert r["data_source"] == "synthetic"
    print("OK  coordinates inside Bengaluru; severity/value in the right place; every event labelled synthetic")

    conn = db.connect(Path(tempfile.mkdtemp()) / "test.db")
    fake = FakeProducer()
    with contextlib.redirect_stdout(io.StringIO()):
        stats = prod.run(rate=0, limit=50, dry_run=False, bad_every=10, producer=fake, conn=conn)
    assert stats["sent"] == 50 and stats["bad_sent"] == 5 and stats["errors"] == 0, stats
    assert stats["acked"] == 55, stats
    assert len(fake.messages) == 55
    good = [json.loads(m[2]) for m in fake.messages if m[1] is not None]
    assert len(good) == 50
    for e in good:
        assert list(e.keys()) == REQUIRED, list(e.keys())
        assert datetime.fromisoformat(e["timestamp"]).tzinfo is not None
    assert all(m[0] == "urban.events" for m in fake.messages)
    print("OK  50 valid + 5 malformed messages produced; every valid event has all", len(REQUIRED), "fields")

    status = db.get_component_status(conn, "producer")
    assert status["state"] == "finished", status
    d = status["detail"]
    assert d["sent"] == 50 and d["malformed_sent"] == 5 and d["acked"] == 55 and d["failed"] == 0 and d["planned"] == 50, d
    print("OK  producer heartbeat written to SQLite: state=finished, sent/acked counters match what was published")

    bad = [m[2] for m in fake.messages if m[1] is None]
    kinds_seen = set()
    for payload in bad:
        try:
            e = json.loads(payload)
        except json.JSONDecodeError:
            kinds_seen.add("invalid_json"); continue
        if "latitude" not in e: kinds_seen.add("missing_latitude")
        elif e["severity"] == 15: kinds_seen.add("severity_out_of_range")
        elif e["latitude"] > 70: kinds_seen.add("swapped_coordinates")
        elif e["event_type"] == "ALIEN_INVASION": kinds_seen.add("unknown_event_type")
    assert kinds_seen == set(prod.BAD_KINDS), kinds_seen
    print("OK  all 5 kinds of malformed message are generated:", sorted(kinds_seen))

    class Failing(FakeProducer):
        def send(self, topic, key=None, value=None):
            raise RuntimeError("broker down")
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            prod.run(rate=0, limit=5, dry_run=False, bad_every=0, producer=Failing(), conn=conn)
        raise AssertionError("expected failure")
    except RuntimeError:
        pass
    st = db.get_component_status(conn, "producer")
    assert st["state"] == "error" and "broker down" in st["detail"]["last_error"], st
    print("OK  a producer failure is reported as state=error with the error message")
    print("\nAll producer checks passed.")


if __name__ == "__main__":
    main()