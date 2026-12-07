"""
FastAPI backend. Reads SQLite and Kafka offsets; the browser never talks to Kafka.

    python -m backend.api.app            # http://127.0.0.1:8000  (serves the frontend too)

Every number comes from the database or the broker. A metric that cannot be measured is returned as null,
and Kafka sections say {"available": false, "reason": ...} when the broker cannot be reached.
"""
import asyncio
import json
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles

from backend.config import ROOT
from backend.database import db
from backend.services import analytics
from backend.streaming.consumer import PAUSE_FLAG

FRONTEND_DIR = ROOT / "frontend"


def default_reader_factory():
    from backend.streaming.kafka_metrics import create_reader
    return create_reader()


def create_app(db_path=None, reader_factory=default_reader_factory, sample_interval_s: float | None = 2.0,
               live_interval_s: float = 1.0) -> FastAPI:
    """`reader_factory=None` disables Kafka (metrics report it as unavailable). Tests pass a temp db_path."""

    def conn():
        return db.connect(db_path)

    stop = threading.Event()

    def sampler():
        """Records consumer lag over time so the UI can show it growing and draining."""
        while not stop.wait(sample_interval_s):
            try:
                kafka = analytics.kafka_section(reader_factory)
                if kafka.get("available") and kafka.get("events"):
                    c = conn()
                    try:
                        analytics.record_lag_sample(c, kafka["events"]["lag"])
                    finally:
                        c.close()
            except Exception:
                pass

    @asynccontextmanager
    async def lifespan(app):
        thread = None
        if reader_factory is not None and sample_interval_s:
            thread = threading.Thread(target=sampler, daemon=True)
            thread.start()
        yield
        stop.set()

    app = FastAPI(title="GeoAgentic Urban Planning API", lifespan=lifespan)

    def with_conn(fn):
        c = conn()
        try:
            return fn(c)
        finally:
            c.close()

    # ---------------------------------------------------------------- health and stream
    @app.get("/api/health")
    def health():
        def f(c):
            comps = analytics.components(c)
            kafka = analytics.kafka_section(reader_factory)
            return {"components": comps, "kafka_reachable": kafka["available"],
                    "kafka_reason": kafka.get("reason"), "database": str(db.DB_PATH if db_path is None else db_path)}
        return with_conn(f)

    @app.get("/api/stream/metrics")
    def stream_metrics():
        return with_conn(lambda c: analytics.stream_metrics(c, reader_factory))

    @app.get("/api/stream/lag-history")
    def lag_history(limit: int = Query(300, ge=1, le=2000)):
        return with_conn(lambda c: {"samples": analytics.lag_history(c, limit)})

    @app.get("/api/stream/events")
    def stream_events(limit: int = Query(50, ge=1, le=500)):
        return with_conn(lambda c: {"events": db.recent_events(c, limit)})

    @app.get("/api/stream/events/{event_id}/trace")
    def trace(event_id: str):
        t = with_conn(lambda c: analytics.event_trace(c, event_id))
        if t is None:
            raise HTTPException(404, f"no trace for {event_id}")
        return t

    @app.post("/api/stream/consumer/pause")
    def pause():
        with_conn(lambda c: db.set_flag(c, PAUSE_FLAG, "1"))
        return {"consumer_paused": True}

    @app.post("/api/stream/consumer/resume")
    def resume():
        with_conn(lambda c: db.set_flag(c, PAUSE_FLAG, "0"))
        return {"consumer_paused": False}

    @app.post("/api/agents/worker/pause")
    def pause_agents():
        with_conn(lambda c: db.set_flag(c, analytics.AGENT_PAUSE_FLAG, "1"))
        return {"agent_worker_paused": True}

    @app.post("/api/agents/worker/resume")
    def resume_agents():
        with_conn(lambda c: db.set_flag(c, analytics.AGENT_PAUSE_FLAG, "0"))
        return {"agent_worker_paused": False}

    # ---------------------------------------------------------------- operations
    @app.get("/api/ops/summary")
    def ops_summary():
        return with_conn(analytics.ops_summary)

    @app.get("/api/ops/high-priority")
    def high_priority(limit: int = Query(20, ge=1, le=200)):
        return with_conn(lambda c: {"requests": analytics.high_priority(c, limit)})

    @app.get("/api/ops/map")
    def ops_map(sensors: bool = True):
        return with_conn(lambda c: analytics.map_geojson(c, sensors))

    @app.get("/api/ops/requests/{event_id}")
    def request_detail(event_id: str):
        d = with_conn(lambda c: analytics.request_detail(c, event_id))
        if d is None:
            raise HTTPException(404, f"unknown event {event_id}")
        return d

    # ---------------------------------------------------------------- agents
    @app.get("/api/agents/orchestrations")
    def orchestrations(limit: int = Query(30, ge=1, le=200)):
        def f(c):
            return {**analytics.orchestration_list(c, limit), "reasoning_mix": analytics.reasoning_mix(c)}
        return with_conn(f)

    @app.get("/api/agents/orchestrations/{event_id}")
    def orchestration(event_id: str):
        from backend.database import agent_store
        d = with_conn(lambda c: agent_store.get_orchestration(c, event_id))
        if d is None:
            raise HTTPException(404, f"no orchestration for {event_id}")
        return d

    # ---------------------------------------------------------------- live updates (Server-Sent Events)
    @app.get("/api/live")
    async def live(request_once: bool = False):
        async def gen():
            cursor = {"events": 0, "orch": "", "comp": None}
            first = True
            while True:
                def poll():
                    c = conn()
                    try:
                        return live_changes(c, cursor)
                    finally:
                        c.close()
                msgs = await asyncio.to_thread(poll)
                if first:
                    yield "retry: 2000\n\n"
                    first = False
                for kind, data in msgs:
                    yield f"event: {kind}\ndata: {json.dumps(data, default=str)}\n\n"
                if not msgs:
                    yield ": keep-alive\n\n"
                if request_once:
                    return
                await asyncio.sleep(live_interval_s)
        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    if FRONTEND_DIR.exists():
        app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")
    return app


def live_changes(c, cursor: dict) -> list[tuple[str, dict]]:
    """What changed since the last poll. `cursor` is updated in place. First call sends only the current baseline."""
    out = []
    rows = c.execute(
        """SELECT e.rowid AS rid, e.event_id, e.event_category, e.event_type, e.severity, e.value, e.latency_ms,
                  e.processed_at, r.priority_score, r.priority_category
           FROM events e LEFT JOIN enriched_requests r ON r.event_id = e.event_id
           WHERE e.rowid > ? ORDER BY e.rowid LIMIT 200""", (cursor["events"],)).fetchall()
    if rows:
        cursor["events"] = rows[-1]["rid"]
        out.append(("events", {"events": [{k: r[k] for k in r.keys() if k != "rid"} for r in rows]}))
    comps = analytics.components(c)
    snapshot = {k: v["state"] for k, v in comps.items()}
    if snapshot != cursor["comp"]:
        cursor["comp"] = snapshot
        out.append(("components", {"components": comps}))
    orch = c.execute("SELECT event_id, status, COALESCE(finished_at, started_at) AS ts FROM orchestrations "
                     "WHERE COALESCE(finished_at, started_at) > ? ORDER BY ts", (cursor["orch"],)).fetchall()
    if orch:
        cursor["orch"] = orch[-1]["ts"]
        out.append(("orchestrations", {"orchestrations": [dict(o) for o in orch]}))
    return out


app = None


def main():
    import uvicorn
    uvicorn.run(create_app(), host="127.0.0.1", port=8000)


if __name__ == "__main__":
    main()
