"""
Throughput and latency at several producer rates. REQUIRES the stack to be running (scripts/start_stack.sh).
For each rate it sends --limit events, waits for the consumer to drain, and reads latency from the database
(only events stored during that run; the database is WIPED before each rate). Results go to docs/evaluation_stream.md. Run on the machine with Kafka.

    python -m scripts.evaluate_stream --rates 5 20 50 --limit 300
"""
import argparse
import subprocess
import sys
import time

from backend.config import ROOT
from backend.database import db
from backend.services import analytics
from backend.streaming.kafka_metrics import create_reader, get_metrics


def lag():
    r = create_reader()
    try:
        return get_metrics(r)["events"]["lag"]
    finally:
        r.close(autocommit=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=float, nargs="+", default=[5, 20, 50])
    ap.add_argument("--limit", type=int, default=300)
    args = ap.parse_args()
    conn = db.connect()
    rows = []
    for rate in args.rates:
        # event ids repeat on every replay and are stored once, so each run starts from an empty events table
        db.reset(conn)
        since = db.now_iso()
        t0 = time.time()
        subprocess.run([sys.executable, "-m", "backend.streaming.producer", "--rate", str(rate), "--limit", str(args.limit)], check=True)
        sent_s = time.time() - t0
        while lag() > 0 and time.time() - t0 < sent_s + 120:
            time.sleep(0.5)
        drained_s = time.time() - t0
        lats = sorted(r[0] for r in conn.execute("SELECT latency_ms FROM events WHERE processed_at >= ?", (since,)))
        rows.append((rate, len(lats), round(len(lats) / drained_s, 1), analytics.percentile(lats, 0.5),
                     analytics.percentile(lats, 0.95), lats[-1] if lats else None))
        print(rows[-1])
    out = ["# Stream throughput and latency", "", "| target rate (ev/s) | stored | achieved (ev/s, incl. drain) | p50 ms | p95 ms | max ms |", "|---|---|---|---|---|---|"]
    out += [f"| {r[0]:g} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} |" for r in rows]
    (ROOT / "docs" / "evaluation_stream.md").write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
