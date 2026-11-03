"""
Tests validation, SQLite storage, traces, heartbeats, pause/resume and the consumer loop WITHOUT Kafka.
Run from the project root:   python -m tests.test_consumer_pipeline
"""
import contextlib
import io
import tempfile
import time
from collections import namedtuple
from pathlib import Path

from kafka import TopicPartition

from backend.database import db
from backend.streaming import consumer as cons
from backend.streaming import kafka_metrics
from backend.streaming import producer as prod
from backend.streaming.validation import validate_event

Record = namedtuple("Record", "partition offset value timestamp")
TP = TopicPartition("urban.events", 0)
quiet = lambda *_: None


class FakeFuture:
    def add_callback(self, fn): fn(None); return self
    def add_errback(self, fn): return self


class FakeProducer:
    def __init__(self): self.messages = []
    def send(self, topic, key=None, value=None):
        self.messages.append((key, value)); return FakeFuture()
    def flush(self): pass
    def close(self): pass


class FakeConsumer:
    """Serves records in batches of 25. Honours pause()/resume() like a real consumer. `hook(n)` runs inside poll #n."""
    def __init__(self, records, hook=None):
        self.queue = [records[i:i + 25] for i in range(0, len(records), 25)]
        self._paused, self.hook, self.polls, self.commits = set(), hook, 0, 0
    def assignment(self): return {TP}
    def paused(self): return set(self._paused)
    def pause(self, *tps): self._paused.update(tps)
    def resume(self, *tps): self._paused.difference_update(tps)
    def poll(self, timeout_ms=0, max_records=None):
        self.polls += 1
        if self.hook: self.hook(self.polls)
        if TP in self._paused or not self.queue: return {}
        return {TP: self.queue.pop(0)}
    def commit(self): self.commits += 1


def make_stream(n_valid=60, bad_every=10):
    fake = FakeProducer()
    with contextlib.redirect_stdout(io.StringIO()):
        prod.run(rate=0, limit=n_valid, dry_run=False, bad_every=bad_every, producer=fake)
    return [Record(0, i, value, int(time.time() * 1000)) for i, (_, value) in enumerate(fake.messages)]


def new_db():
    return db.connect(Path(tempfile.mkdtemp()) / "test.db")


def main():
    # ---- 1. validation ----------------------------------------------------------------
    rows = prod.build_event_rows()
    good_req = next(r for r in rows if r["event_category"] == "REQUEST")
    good_sen = next(r for r in rows if r["event_category"] == "SENSOR")
    for r in (good_req, good_sen):
        clean, errs = validate_event(prod.encode(prod.stamp(r)))
        assert errs == [] and clean["event_time"].endswith("+00:00"), errs
    print("OK  valid request and valid sensor event accepted")
    expected = {"invalid_json": "invalid JSON", "missing_latitude": "missing fields: latitude",
                "severity_out_of_range": "severity", "swapped_coordinates": "outside Bengaluru",
                "unknown_event_type": "unknown"}
    for i, kind in enumerate(prod.BAD_KINDS):
        _, payload = prod.make_bad_message(i, good_req)
        clean, errs = validate_event(payload)
        assert clean is None and errs and expected[kind] in "; ".join(errs), (kind, errs)
    for payload in (b"\xff\xfe", b"[1,2,3]", b'"hello"', b"null", b""):
        assert validate_event(payload)[0] is None
    print("OK  all 5 malformed kinds, garbage bytes, arrays and empty payloads rejected with a reason")

    # ---- 2. consumer loop, storage, traces ----------------------------------------------
    conn, dlq = new_db(), []
    stream = make_stream(60, 10)                                  # 60 valid + 6 malformed = 66 messages
    c1 = FakeConsumer(stream)
    stats = cons.run(c1, conn, dlq.append, idle_timeout=0, poll_ms=0, log=quiet)
    s = db.summary(conn)
    assert stats["total"] == 66 and stats["stored"] == 60 and stats["rejected"] == 6, dict(stats)
    assert s["events_total"] == 60 and s["rejected"] == {"validation_error": 6} and len(dlq) == 6, (s, len(dlq))
    assert c1.commits == 3
    print("OK  consumer stored 60, rejected 6 (all sent to the DLQ), committed offsets after each of 3 batches")

    stored_id = conn.execute("SELECT event_id FROM events ORDER BY kafka_offset LIMIT 1").fetchone()[0]
    trace = db.get_trace(conn, stored_id)
    assert [t["stage"] for t in trace] == ["PRODUCED", "PUBLISHED", "CONSUMED", "VALIDATED", "STORED"], trace
    times = [t["ts"] for t in trace]
    assert times == sorted(times), times
    rej_key = conn.execute("SELECT 'offset:'||kafka_partition||':'||kafka_offset FROM rejected_events LIMIT 1").fetchone()[0]
    assert [t["stage"] for t in db.get_trace(conn, rej_key)] == ["CONSUMED", "REJECTED"]
    recent = db.recent_events(conn, 100)
    assert len(recent) == 66 and {r["status"] for r in recent} == {"stored", "validation_error"}
    print("OK  every event has a stage-by-stage trace with increasing real timestamps; recent-events query works")

    row = db.get_component_status(conn, "consumer")
    assert row["state"] == "stopped" and row["detail"]["stored"] == 60 and row["detail"]["rejected"] == 6, row
    print("OK  consumer heartbeat: state=stopped, counters match the database")

    # ---- 3. replay is harmless -------------------------------------------------------------
    stats2 = cons.run(FakeConsumer(stream), conn, dlq.append, idle_timeout=0, poll_ms=0, log=quiet)
    assert stats2["stored"] == 0 and stats2["duplicate"] == 60 and stats2["duplicate_rejected"] == 6, dict(stats2)
    assert db.summary(conn)["events_total"] == 60 and len(dlq) == 6
    assert conn.execute("SELECT COUNT(*) FROM event_trace WHERE stage='STORED'").fetchone()[0] == 60
    print("OK  replaying the same 66 messages creates no duplicate rows, traces or DLQ messages")

    # ---- 4. pause / resume -------------------------------------------------------------------
    conn, dlq, snap = new_db(), [], {}
    def hook(n):
        if n == 2: db.set_flag(conn, cons.PAUSE_FLAG, "1")           # dashboard clicks "pause"
        if n == 3: snap["stored_3"] = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        if n == 5:
            snap["stored_5"] = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            snap["state_5"] = db.get_component_status(conn, "consumer")["state"]
        if n == 6: db.set_flag(conn, cons.PAUSE_FLAG, "0")           # dashboard clicks "resume"
    c = FakeConsumer(stream, hook)
    stats = cons.run(c, conn, dlq.append, max_events=66, poll_ms=0, log=quiet)
    assert snap["state_5"] == "paused", snap
    assert snap["stored_3"] == snap["stored_5"] < 60, snap          # nothing processed while paused
    assert stats["stored"] == 60 and stats["rejected"] == 6         # everything caught up after resume
    print(f"OK  pause/resume: state=paused, stored stayed at {snap['stored_5']} while paused, caught up to 60 after resume")

    # ---- 5. processing errors do not stop the stream -------------------------------------------
    conn, dlq = new_db(), []
    def flaky_enrich(event):
        if event["event_id"].endswith("3"): raise ValueError("enrichment failed")
        return {"stages": {"ENRICHED": db.now_iso()}}
    stats = cons.run(FakeConsumer(stream), conn, dlq.append, enrich=flaky_enrich, idle_timeout=0, poll_ms=0, log=quiet)
    n_fail = sum(1 for r in prod.build_event_rows()[:60] if r["event_id"].endswith("3"))
    assert stats["error"] == n_fail > 0 and stats["stored"] == 60 - n_fail, (dict(stats), n_fail)
    assert any(m["kind"] == "processing_error" for m in dlq)
    ok_id = conn.execute("SELECT event_id FROM events LIMIT 1").fetchone()[0]
    assert "ENRICHED" in [t["stage"] for t in db.get_trace(conn, ok_id)]
    assert db.summary(conn)["rejected"].get("processing_error") == n_fail
    print(f"OK  {n_fail} events failed enrichment: recorded as processing_error, sent to the DLQ, the stream carried on")

    # ---- 6. infrastructure failure: roll back, do NOT commit the Kafka offset, report state=error ----
    conn = new_db()
    def dlq_down(_): raise RuntimeError("DLQ unavailable")
    c = FakeConsumer(stream)
    try:
        cons.run(c, conn, dlq_down, idle_timeout=0, poll_ms=0, log=quiet)
        raise AssertionError("expected failure")
    except RuntimeError:
        pass
    assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0 and c.commits == 0
    st = db.get_component_status(conn, "consumer")
    assert st["state"] == "error" and "DLQ unavailable" in st["detail"]["last_error"], st
    print("OK  if the DLQ is down the batch is rolled back, no offset is committed, and state=error is reported")

    # ---- 7. Kafka lag arithmetic ---------------------------------------------------------------
    class Reader:
        def __init__(self, committed): self._c = committed
        def partitions_for_topic(self, t): return {0}
        def beginning_offsets(self, tps): return {tp: 0 for tp in tps}
        def end_offsets(self, tps): return {tp: 22 for tp in tps}
        def committed(self, tp): return self._c
    m = kafka_metrics.read_topic_offsets(Reader(12), "urban.events")
    assert (m["messages"], m["consumed"], m["lag"]) == (22, 12, 10), m
    m = kafka_metrics.read_topic_offsets(Reader(None), "urban.events")
    assert m["lag"] == 22, m
    assert "lag" not in kafka_metrics.read_topic_offsets(Reader(5), "urban.events.dlq", with_lag=False)
    print("OK  lag = end offset - committed offset (and = everything when the group has never committed)")
    print("\nAll consumer pipeline checks passed.")


if __name__ == "__main__":
    main()