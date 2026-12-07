"""
Offline preview: fills the database through the REAL consumer loop from an in-memory replay of the producer's
events (no Kafka needed). Geospatial features and priority come from the Phase 2 batch results, not from invented
numbers, so the dashboard shows real (synthetic-dataset) values. Not a substitute for the live Kafka run.

    URBAN_DB=/tmp/demo.db python -m scripts.seed_demo_db --events 300
    URBAN_DB=/tmp/demo.db python -m backend.api.app
"""
import argparse
import contextlib
import io

import pandas as pd

from backend.config import REQUESTS_CSV
from backend.database import agent_store, db
from backend.streaming import consumer as cons
from backend.streaming import producer as prod
from tests.test_consumer_pipeline import FakeConsumer, make_stream


def phase2_enricher():
    df = pd.read_csv(REQUESTS_CSV).set_index("request_id")
    cols = [c for c in db.ENRICHED_COLUMNS if c in df.columns]

    def enrich(event):
        if event["event_category"] != "REQUEST" or event["event_id"] not in df.index:
            return {"stages": {}}
        row = df.loc[event["event_id"]]
        feats = {c: (None if pd.isna(row[c]) else row[c].item() if hasattr(row[c], "item") else row[c]) for c in cols}
        feats["domain"] = str(feats.get("domain"))
        now = db.now_iso()
        return {"stages": {"ENRICHED": now, "PRIORITISED": now}, "enriched": feats}
    return enrich


def seed(conn, n_events=300, bad_every=25, log=print):
    stream = make_stream(n_events, bad_every)
    with contextlib.redirect_stdout(io.StringIO()):
        stats = cons.run(FakeConsumer(stream), conn, lambda m: None, enrich=phase2_enricher(),
                         idle_timeout=0, poll_ms=0, log=lambda *_: None)
    log(f"stored {stats['stored']}, rejected {stats['rejected']}, agent jobs {agent_store.job_counts(conn)}")
    return stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=300)
    args = ap.parse_args()
    seed(db.connect(), args.events)
