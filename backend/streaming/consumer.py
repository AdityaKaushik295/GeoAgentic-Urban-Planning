"""
Kafka consumer: reads urban.events, validates each message, stores valid events in SQLite and routes
invalid ones to the dead-letter topic (and to the rejected_events table).

Everything it does is observable:
  * every pipeline stage of every event is written to event_trace with its real timestamp
  * a heartbeat row ("consumer") in component_status shows running / idle / paused / error / stopped
  * a control flag ("consumer_paused") lets the dashboard pause and resume consumption

Usage (from the project root):
    python -m backend.streaming.consumer                       # run until Ctrl+C
    python -m backend.streaming.consumer --idle-timeout 10     # stop after 10 s with no new messages
    python -m backend.streaming.consumer --group demo2         # new group = re-read the topic from the start

Delivery guarantee: offsets are committed only AFTER the database commit (at-least-once).
If the process dies in between, Kafka re-delivers the batch and the primary keys make the replay harmless.
"""
import argparse
import json
import os
import time
from collections import Counter
from datetime import datetime, timezone

from backend.config import (CONSUMER_GROUP, HEARTBEAT_INTERVAL_S, IDLE_AFTER_S, KAFKA_BOOTSTRAP,
                            TOPIC_DLQ, TOPIC_EVENTS)
from backend.database import agent_store, db
from backend.streaming.validation import extract_event_id, validate_event

PAUSE_FLAG = "consumer_paused"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _reject(conn, kind, reason, event_id, payload, partition, offset, t_consumed, t_now, dlq_send):
    """Record a failed message once (replays are ignored) and send it to the dead-letter topic."""
    raw_text = payload.decode("utf-8", errors="replace") if isinstance(payload, (bytes, bytearray)) else str(payload)
    is_new = db.insert_rejected(conn, partition, offset, kind, event_id, reason, raw_text, db.iso(t_consumed))
    if not is_new:
        return "duplicate_rejected"
    key = f"offset:{partition}:{offset}"
    db.add_trace(conn, key, "CONSUMED", db.iso(t_consumed))
    db.add_trace(conn, key, "REJECTED" if kind == "validation_error" else "FAILED", db.iso(t_now), reason)
    dlq_send({"kind": kind, "reason": reason, "event_id": event_id, "source_topic": TOPIC_EVENTS,
              "source_partition": partition, "source_offset": offset, "raw_payload": raw_text,
              "rejected_at": db.iso(t_now)})
    return "rejected" if kind == "validation_error" else "error"


def process_record(conn, payload: bytes, partition: int, offset: int, dlq_send, kafka_ts_ms=None,
                   enrich=None, clock=_utc_now):
    """
    Handle ONE message. Returns (outcome, latency_ms).
    Outcomes: stored | duplicate | rejected | error | duplicate_rejected

    `enrich` is the hook for Step 5 (geospatial enrichment + priority). It receives the clean event and may
    return {"stages": {"ENRICHED": iso_ts, "PRIORITISED": iso_ts}}. If it raises, the message is a
    processing_error: recorded, sent to the DLQ, and the consumer carries on.
    """
    t_consumed = clock()
    event, errors = validate_event(payload)
    t_validated = clock()

    if errors:
        outcome = _reject(conn, "validation_error", "; ".join(errors), extract_event_id(payload), payload,
                          partition, offset, t_consumed, t_validated, dlq_send)
        return outcome, None

    stages, enriched = {}, None
    if enrich is not None:
        try:
            result = enrich(event) or {}
            stages, enriched = result.get("stages", {}), result.get("enriched")
        except Exception as exc:
            outcome = _reject(conn, "processing_error", f"{type(exc).__name__}: {exc}", event["event_id"], payload,
                              partition, offset, t_consumed, clock(), dlq_send)
            return outcome, None

    t_stored = clock()
    sent_at = datetime.fromisoformat(event["event_time"])
    latency_ms = max(0.0, (t_stored - sent_at).total_seconds() * 1000)
    process_ms = max(0.0, (t_stored - t_consumed).total_seconds() * 1000)
    is_new = db.insert_event(conn, event, partition, offset, db.iso(t_stored), latency_ms, process_ms)
    if not is_new:
        return "duplicate", latency_ms
    queued = False
    if enriched:
        db.insert_enriched(conn, event["event_id"], enriched)
        # High-priority, still-open requests are queued for the agents (replays are ignored)
        if enriched["priority_category"] == "High" and enriched["is_active"]:
            queued = agent_store.enqueue_job(conn, event["event_id"], enriched["priority_score"])

    key = event["event_id"]
    db.add_trace(conn, key, "PRODUCED", event["event_time"], f"created by {event['source']}")
    if kafka_ts_ms:
        published = datetime.fromtimestamp(kafka_ts_ms / 1000, tz=timezone.utc)
        db.add_trace(conn, key, "PUBLISHED", db.iso(published), f"Kafka partition {partition}, offset {offset}")
    db.add_trace(conn, key, "CONSUMED", db.iso(t_consumed))
    db.add_trace(conn, key, "VALIDATED", db.iso(t_validated))
    for stage, ts in stages.items():
        db.add_trace(conn, key, stage, ts)
    db.add_trace(conn, key, "STORED", db.iso(t_stored), f"end-to-end {latency_ms:.1f} ms")
    if queued:
        db.add_trace(conn, key, "AGENTS_QUEUED", db.iso(clock()), "High priority")
    return "stored", latency_ms


def run(consumer, conn, dlq_send, enrich=None, max_events=None, idle_timeout=None, batch_size=100,
        poll_ms=1000, log=print, clock=time.monotonic, group_id=CONSUMER_GROUP) -> Counter:
    stats = Counter()
    latencies: list[float] = []
    last = {"event_id": None, "error": None}
    started_at, t_start = db.now_iso(), clock()
    last_message, last_beat, prev_state = t_start, -1e9, None
    batches, was_paused = 0, False

    def beat(state, force=False):
        nonlocal last_beat, prev_state
        now = clock()
        if not (force or state != prev_state or now - last_beat >= HEARTBEAT_INTERVAL_S):
            return
        last_beat, prev_state = now, state
        db.set_component_status(conn, "consumer", state, {
            "group": group_id, "consumed": stats["total"], "stored": stats["stored"],
            "rejected": stats["rejected"], "errors": stats["error"],
            "duplicates": stats["duplicate"] + stats["duplicate_rejected"],
            "avg_latency_ms": round(sum(latencies) / len(latencies), 1) if latencies else None,
            "last_event_id": last["event_id"], "last_error": last["error"], "batches": batches,
            "started_at": started_at, "pid": os.getpid()})

    log(f"Consuming '{TOPIC_EVENTS}'. Ctrl+C to stop.")
    final_state = "stopped"
    try:
        beat("running", force=True)
        while True:
            # --- pause / resume (controlled from the dashboard or `control pause|resume`) ---
            want_pause = db.get_flag(conn, PAUSE_FLAG) == "1"
            if want_pause:
                to_pause = [tp for tp in consumer.assignment() if tp not in consumer.paused()]
                if to_pause:
                    consumer.pause(*to_pause)
            else:
                to_resume = list(consumer.paused())
                if to_resume:
                    consumer.resume(*to_resume)
            if want_pause != was_paused:
                log("PAUSED: not reading new messages (the producer can keep publishing)." if want_pause
                    else "RESUMED: reading the backlog.")
                was_paused = want_pause

            idle = clock() - last_message >= IDLE_AFTER_S
            beat("paused" if want_pause else ("idle" if idle else "running"))

            polled = consumer.poll(timeout_ms=poll_ms, max_records=batch_size)
            records = [r for recs in polled.values() for r in recs]
            if not records:
                if idle_timeout is not None and not want_pause and clock() - last_message >= idle_timeout:
                    log(f"No new messages for {idle_timeout}s, stopping.")
                    break
                continue

            last_message = clock()
            batches += 1
            batch = Counter()
            try:
                for rec in records:
                    outcome, latency = process_record(conn, rec.value, rec.partition, rec.offset, dlq_send,
                                                      kafka_ts_ms=getattr(rec, "timestamp", None), enrich=enrich)
                    batch[outcome] += 1
                    if outcome == "stored":
                        latencies.append(latency)
                conn.commit()          # 1) make the batch durable in SQLite ...
                consumer.commit()      # 2) ... only then tell Kafka we are done with it
            except Exception:
                conn.rollback()
                raise
            stats.update(batch)
            stats["total"] += len(records)
            last["event_id"] = f"offset {records[-1].offset}"
            avg = sum(latencies) / len(latencies) if latencies else 0
            log(f"batch {batches:>3}: {len(records):>3} msgs | stored {batch['stored']:>3} | "
                f"rejected {batch['rejected']:>2} | errors {batch['error']:>2} | "
                f"duplicates {batch['duplicate'] + batch['duplicate_rejected']:>2} || total {stats['total']:>5} "
                f"| avg latency {avg:.0f} ms")
            beat("running", force=True)
            if max_events and stats["total"] >= max_events:
                log(f"Reached --max-events {max_events}, stopping.")
                break
    except KeyboardInterrupt:
        log("\nStopped by user.")
    except Exception as exc:
        last["error"] = f"{type(exc).__name__}: {exc}"
        final_state = "error"
        raise
    finally:
        beat(final_state, force=True)

    avg = round(sum(latencies) / len(latencies), 1) if latencies else 0
    log(f"Done. messages {stats['total']} | stored {stats['stored']} | rejected {stats['rejected']} | "
        f"errors {stats['error']} | duplicates {stats['duplicate'] + stats['duplicate_rejected']} | avg latency {avg} ms")
    return stats


def create_consumer(group_id: str):
    from kafka import KafkaConsumer
    return KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset="earliest",     # a brand-new group starts at the beginning of the topic
        enable_auto_commit=False,         # we commit manually, after SQLite has the data
        max_poll_records=500,
    )


def create_dlq_sender():
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all", retries=5)

    def send(payload: dict):
        # .get() waits for the broker to confirm, so a DLQ message is never silently lost
        producer.send(TOPIC_DLQ, value=json.dumps(payload).encode("utf-8")).get(timeout=10)
    send.close = producer.close
    return send


def main():
    ap = argparse.ArgumentParser(description="Consume urban events into SQLite.")
    ap.add_argument("--group", default=CONSUMER_GROUP, help="consumer group id (default %(default)s)")
    ap.add_argument("--max-events", type=int, default=None, help="stop after N messages")
    ap.add_argument("--idle-timeout", type=float, default=None, help="stop after N seconds without messages")
    ap.add_argument("--batch-size", type=int, default=100)
    args = ap.parse_args()

    conn = db.connect()
    db.set_flag(conn, PAUSE_FLAG, "0")      # always start in the running state
    print(f"Database: {db.DB_PATH}\nBroker:   {KAFKA_BOOTSTRAP} | group: {args.group}")
    from backend.services.enrichment import build_enricher
    enrich = build_enricher(conn)          # loads roads, facilities and tanks, and restores the live context
    consumer, dlq_send = create_consumer(args.group), create_dlq_sender()
    try:
        run(consumer, conn, dlq_send, enrich=enrich, max_events=args.max_events, idle_timeout=args.idle_timeout,
            batch_size=args.batch_size, group_id=args.group)
    finally:
        consumer.close()
        dlq_send.close()
        conn.close()


if __name__ == "__main__":
    main()