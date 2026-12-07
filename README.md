# A Real-Time Geo-Agentic Framework for Intelligent Urban Planning

An academic prototype that combines **real-time event streaming (Apache Kafka)**, **geospatial analytics**
and **collaborating AI agents** to turn simulated urban infrastructure events in **Bengaluru** into prioritised,
explainable planning recommendations.

> **Data honesty.** Roads and facilities are real (OpenStreetMap). Water tanks, urban requests and sensor
> events are **synthetic**. Every stored event carries `data_source = "synthetic"` and nothing in this project
> should ever be presented as a real municipal complaint or sensor feed.

---

## 1. Where the project stands

**Rough overall progress: about 85 %** (my estimate, weighted by effort). The API, frontend, scripts and offline tests are written; what is left is running everything once against real Kafka and Gemini (section 6).

| Area | Status |
|---|---|
| Data collection, EDA, feature engineering (notebooks) | Done |
| Kafka infrastructure, producer, consumer, SQLite storage | Done, tested on your machine |
| Monitoring instrumentation (heartbeats, traces, lag, pause/resume) | Done, tested on your machine |
| Geospatial enrichment and priority scoring in the stream | Built, passes offline tests (confirm on your machine, section 6) |
| Four-agent layer (Road, Water, Traffic, Planning Coordinator) with Gemini | Built, passes offline tests with a scripted fake Gemini. **Not yet run against the real Gemini API** |
| Backend API (REST + live updates + controls) | Built, passes `tests.test_api` (offline). Not yet run against a live broker |
| Frontend with three views | Built (static HTML/JS, Leaflet, Chart.js). Rendered and checked in headless Chrome against a live stack (`?nolive&view=…&event=…` for screenshots) |
| End-to-end test, demo script, evaluation | Offline end-to-end test, start/stop/reset scripts, demo script, priority sensitivity done. Live end-to-end, stream benchmark and Gemini-vs-rules comparison still need your machine |

### Checked against the original project requirements

| Requirement | State |
|---|---|
| At least two collaborating agents | Four agents built (three specialists + coordinator); live Gemini run still to confirm |
| Kafka genuinely integrated | Yes: producer, topic, consumer group with manual offset commits, dead-letter topic, lag measurement |
| Real or simulated real-time ingestion | Yes: the producer replays 3,000 synthetic events at a chosen rate with fresh timestamps |
| Stream processing and analytics | Partly: validation, live enrichment, latency and throughput data exist; analytics views and API still to build |
| Geospatial analysis on real coordinates | Yes: EPSG:32643 distances, road buffers, nearest facilities and tanks, sensor and request density |
| Agentic AI using tools | Built: agents call tools on real data and reason over the results; needs the live Gemini confirmation |
| Dashboard | Built and checked in a browser |

---

## Quick start: all commands to run the project

Run every command from the project root (`GeoAgentic-Urban-Planning/`). Commands are for bash; on Windows PowerShell
use `python` and activate the venv with `.venv\Scripts\Activate.ps1`. Details for each step are in sections 4 and 6b.

### 0. Get the code and install

```bash
git clone https://github.com/AdityaKaushik295/GeoAgentic-Urban-Planning.git
cd GeoAgentic-Urban-Planning
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Data: unzip `bengaluru_urban_data.zip` into `data/raw/` (needs `roads.geojson`, `facilities.geojson`) and
`bengaluru_phase2_outputs.zip` into `data/processed/`.

### 1. Configure (`.env` in the project root, never committed)

```bash
cat > .env <<'ENV'
GEMINI_API_KEY=your-key
GEMINI_MODEL=gemini-3.5-flash-lite
GEMINI_RPM=8
ENV
python -m backend.agents.gemini_check        # one tiny live call: verifies key, model and quota
```

Optional variables: `AGENT_MODE=rules` (never call Gemini), `URBAN_DB=<path>`, `KAFKA_BOOTSTRAP=localhost:9092`.

### 2a. Run everything with the scripts (recommended)

```bash
scripts/start_stack.sh                       # Kafka (Docker, or local Kafka if no Docker) + topics + consumer + agent worker + API
scripts/start_stack.sh --rules               # same, but agents use rules only (no Gemini calls)
python -m backend.streaming.producer --rate 10 --limit 600    # start streaming events
# open the dashboard: http://127.0.0.1:8000     logs: logs/*.log
```

### 2b. Or run each piece by hand

```bash
docker compose up -d && docker compose ps    # wait for "healthy"
# first time only:
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic urban.events --partitions 1 --replication-factor 1
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic urban.events.dlq --partitions 1 --replication-factor 1

python -m backend.streaming.consumer                          # terminal 1
python -m backend.services.agent_worker --max-jobs 3          # terminal 2 (add --rules to skip Gemini)
python -m backend.api.app                                     # terminal 3 -> http://127.0.0.1:8000
python -m backend.streaming.producer --rate 10 --limit 600    # terminal 4
```

Without Docker (needs Java 11+ and Kafka 3.9.1 in `~/opt/kafka_2.13-3.9.1` or `$KAFKA_HOME`):

```bash
scripts/kafka_local.sh start                 # also creates the topics
scripts/kafka_local.sh stop
```

Producer options: `--dry-run` (print events, no Kafka), `--bad-every N` (inject malformed messages for the DLQ).

### 3. Offline preview (no Kafka, no Gemini)

```bash
URBAN_DB=/tmp/demo.db python -m scripts.seed_demo_db --events 300
URBAN_DB=/tmp/demo.db python -m backend.api.app               # http://127.0.0.1:8000
```

### 4. Tests

```bash
python -m tests.test_producer_events
python -m tests.test_consumer_pipeline
python -m tests.test_enrichment
python -m tests.test_agents
python -m tests.test_api
python -m tests.test_end_to_end
python -m tests.test_kafka_connection        # needs Kafka running
```

### 5. Evaluations (results written to `docs/`)

```bash
python -m scripts.evaluate_priority                           # priority-score sensitivity, no Kafka/Gemini
python -m scripts.evaluate_stream --rates 5 20 50 --limit 300 # throughput/latency; needs the stack running, WIPES the DB
python -m scripts.compare_agents --events 5 --fake            # Gemini vs rules, dry run with fake Gemini
python -m scripts.compare_agents --events 5                   # same with the real Gemini API
```

### 6. Inspect and control a running stack

```bash
python -m backend.database.db                       # counts, latency, recent messages
python -m backend.database.db --trace REQ_00379     # every pipeline stage of one event
python -m backend.database.agent_store              # job queue and latest orchestrations
python -m backend.database.agent_store REQ_00379    # full agent timeline of one event
python -m backend.streaming.kafka_metrics           # messages, consumed, lag
python -m backend.streaming.control status          # component states
python -m backend.streaming.control pause           # consumer stops reading
python -m backend.streaming.control resume
```

### 7. Reset and stop

```bash
scripts/reset_stack.sh                       # asks first; recreates topics and wipes the database
scripts/stop_stack.sh                        # stops consumer, agent worker and API
docker compose down                          # stops Kafka (add -v to also delete its stored events)
```

---

## 2. Architecture

```
                 +------------------+        +-------------------------+
 Phase 2 data -> | Kafka producer   | -----> | Kafka (Docker, KRaft)   |
 (3,000 events)  | rate, malformed  |        | urban.events            |
                 | injection, beat  |        | urban.events.dlq        |
                 +------------------+        +-----------+-------------+
                                                         |
                                            +------------v-------------+
                                            | Consumer (group           |
                                            |   urban-consumer)         |
                                            | validate -> enrich ->     |
                                            | priority -> store         |
                                            | pause/resume, heartbeat   |
                                            +------+--------+----------+
                                                   |        | High priority and still open
                                          bad msgs |        v
                                   +---------------v--+   +--------------------+
                                   | DLQ topic +      |   | agent_jobs queue   |
                                   | rejected_events  |   | (SQLite)           |
                                   +------------------+   +---------+----------+
                                                                    |
   SQLite (outside OneDrive) <-- events, enriched_requests,         v
   event_trace, component_status, control_flags     +----------------------------+
                                                    | Agent worker               |
                                                    | router -> specialists in   |
                                                    | parallel -> coordinator    |
                                                    | tools + 1 Gemini call each |
                                                    +----------------------------+
```

A FastAPI backend (`backend/api/app.py`) reads SQLite and Kafka offsets, and a static frontend (`frontend/`) talks only to that backend, never to Kafka.

### Design decisions worth remembering

- **Lean raw events, live enrichment.** The producer sends only raw fields. The consumer recomputes every
  geospatial feature, and a test proves it matches your Phase 2 notebook.
- **No future leakage.** Features that depend on other events (nearby sensors, nearby requests) use only events
  received so far. Live scores therefore differ from Phase 2 on average by about 4 points; after the whole stream
  they converge (within rounding of sensor values).
- **At-least-once with idempotent writes.** Kafka offsets are committed only after the SQLite commit. Primary keys
  and `INSERT OR IGNORE` make replays harmless.
- **The consumer never waits for agents.** Agents run in a separate worker, fed by a job queue.
- **One Gemini call per agent.** Tools are executed by the agent code; Gemini interprets the evidence. This keeps
  the call count at 2 to 4 per event, which fits the free-tier quota.
- **Honest labelling.** Every agent run is labelled `gemini`, `rules` (no Gemini used) or `rules_fallback`
  (Gemini failed or answered badly). The UI must show this label.
- **SQLite lives outside OneDrive** (`~/geoagentic-data/urban.db`) to avoid sync-related locking.

---

## 3. What is implemented, in detail

### 3.1 Data and notebooks (`notebooks/`)

| Notebook | What it does | Output |
|---|---|---|
| `01_Bengaluru_Urban_Data_Collection_EDA.ipynb` | Downloads OSM roads and facilities (6 km radius around 12.9716 N, 77.5946 E), generates synthetic tanks, requests and sensor events, explores them | `bengaluru_urban_data.zip` |
| `02_Bengaluru_Geospatial_Feature_Engineering.ipynb` | Projects to EPSG:32643, builds proximity, density, sensor, tank and priority features, validates them | `bengaluru_phase2_outputs.zip` |

**Do not re-run notebook 01.** OpenStreetMap changes over time and it would alter the roads and facilities.

| Dataset | Records | Source |
|---|---|---|
| `roads.geojson` | 102,540 segments | Real (OpenStreetMap) |
| `facilities.geojson` | 1,848 points (school 553, hospital 514, clinic 457, college 223, police 80, university 12, fire station 9) | Real (OpenStreetMap) |
| `water_tanks.csv` | 50 | Synthetic |
| `urban_requests.csv` | 1,000 (road damage 343, water shortage 260, pipeline leak 160, new road 145, new water tank 92) | Synthetic |
| `sensor_events.csv` | 2,000 (traffic 1,036, water level 578, water pressure 386) | Synthetic |

Phase 2 outputs in `data/processed/`: `enriched_urban_requests.csv`, `enriched_urban_requests.geojson`
(EPSG:32643 on purpose, used only for proximity work), `enriched_water_tanks.csv`, `sensor_events_clean.csv`,
`phase2_config.json` (all weights, radii and thresholds), `priority_map.html`.

### 3.2 Kafka and the event pipeline (`backend/streaming/`)

| File | Purpose |
|---|---|
| `producer.py` | Interleaves requests and sensors, stamps live UTC timestamps, sends to `urban.events` at `--rate`, can inject 5 kinds of malformed messages (`--bad-every`), counts broker confirmations, writes a heartbeat |
| `validation.py` | Pure validation: JSON, required fields, types, Bengaluru bounding box, severity 1 to 10, sensor values 0 to 100, ISO timestamp with timezone |
| `consumer.py` | Reads, validates, enriches, stores; routes bad messages to the DLQ and `rejected_events`; records a stage trace per event; heartbeat; pause/resume; queues High-priority jobs |
| `kafka_metrics.py` | Reads real begin/end offsets and the group's committed offset, giving messages in topic, consumed and lag |
| `control.py` | CLI: `status`, `pause`, `resume` |

Event schema (what Kafka carries):

```json
{"event_id": "REQ_00379", "event_category": "REQUEST", "event_type": "ROAD_DAMAGE",
 "latitude": 12.97, "longitude": 77.59, "severity": 10, "value": null, "status": "Pending",
 "description": "Reported road damage requiring inspection",
 "timestamp": "2026-11-03T10:30:00.123+00:00", "original_timestamp": "2026-09-01 00:00:00",
 "source": "synthetic_request_generator", "data_source": "synthetic"}
```

Sensor events use `event_category: "SENSOR"` with `value` instead of `severity`.

### 3.3 Database (`backend/database/`, SQLite, WAL mode)

| Table | Contents |
|---|---|
| `events` | Every valid event, with `latency_ms` (end to end) and `process_ms` (inside the consumer) |
| `rejected_events` | Messages that failed validation (`validation_error`) or processing (`processing_error`), unique per Kafka partition and offset |
| `event_trace` | One row per pipeline stage per event with a real timestamp: PRODUCED, PUBLISHED, CONSUMED, VALIDATED, ENRICHED, PRIORITISED, STORED, AGENTS_QUEUED, AGENTS_STARTED, AGENTS_COMPLETE |
| `enriched_requests` | Geospatial features, sub-scores, `priority_score`, `priority_category`, `enrich_ms` |
| `component_status` | Heartbeats of `producer`, `consumer`, `agent_worker` (running, idle, paused, error, stopped, finished) |
| `control_flags` | Switches written by the UI and read by workers (currently `consumer_paused`) |
| `agent_jobs` | Queue of High-priority open requests waiting for the agents |
| `orchestrations`, `agent_runs`, `agent_steps` | One orchestration per event, one run per agent, and every tool call, Gemini call, handoff and error |

### 3.4 Geospatial enrichment and priority (`backend/tools/spatial_tools.py`, `backend/services/enrichment.py`)

Per request, in EPSG:32643:

- distance to the nearest hospital/clinic, school/college/university, and water tank (with that tank's stress)
- road segments within 500 m (and by road class), facilities within 1 km, other requests within 500 m
- average traffic, water pressure and water level sensor readings within 500 m (missing readings stay missing)

**Priority score (heuristic, not a validated municipal policy):**

```
priority = 0.35 * severity + 0.25 * domain_stress + 0.20 * facility_impact + 0.20 * complaint_density
```

All four are 0 to 100. Domain stress is traffic for road requests and tank stress, low pressure and low water
level for water requests. Missing components are skipped and the weights renormalised.
Categories: Low <= 45, Medium <= 65, High > 65. Constants live in `phase2_config.json`.

Full-stream result: 110 High, 540 Medium, 350 Low (Phase 2 batch scoring gives 198, 579, 223).

### 3.5 The agents (`backend/agents/`, `backend/tools/infrastructure_tools.py`, `backend/services/`)

**Trigger.** The consumer queues a request when it is `High` and still open (`status != Resolved`).
In the full-stream replay that is 93 of 1,000 requests.

**Router** (`router.py`, deterministic, stores the reason for every agent selected or skipped):

| Event type | Agents called |
|---|---|
| ROAD_DAMAGE, NEW_ROAD | Road always; Traffic if traffic readings exist within 500 m; Water if a tank within 1 km has stress >= 60 |
| PIPELINE_LEAK | Water always; Road if road segments are nearby (excavation); Traffic if mean traffic >= 50 |
| WATER_SHORTAGE, NEW_WATER_TANK | Water only |
| any of the above | Planning Coordinator, after at least one specialist finishes |

**Tools** (read-only, over real data): `get_request_details`, `get_road_network_context`, `get_nearby_requests`,
`get_nearby_facilities`, `get_traffic_readings`, `get_nearby_tanks`, `get_water_sensor_readings`.

**Flow per event:** router decides, specialists run in parallel (each calls its tools, then makes one Gemini call
returning a structured finding), each finding is handed to the coordinator, the coordinator makes one Gemini call
returning the final plan. Everything is logged as timestamped steps.

**Validation:** a finding is rejected unless every piece of evidence cites a tool that actually ran, and the
coordinator can only name agents that took part. Rejected or failed Gemini output falls back to that agent's
rule-based logic, labelled `rules_fallback`. One failing agent does not stop the others. Jobs are retried once,
and interrupted jobs are re-queued after a crash.

**Gemini** (`llm.py`): standard-library REST client, shared rate limiter (default 8 requests per minute),
retry on short 429s, switch-off for 10 minutes after a quota error, JSON output parsing.
Free-tier quotas are small (reported as roughly 5 to 10 requests per minute and 20 to 500 per day depending on
the model), so a full stream of 93 events would need about 260 calls if every job ran.

Measured in an offline replay of all 93 queued events (rules mode): 169 specialist runs (water 63, road 58,
traffic 48) plus 93 coordinator runs; 1, 2 or 3 specialists for 39, 32 and 22 events; about 9.6 logged steps per
orchestration.

### 3.6 Tests (all run without Kafka or Gemini)

| Command | Covers |
|---|---|
| `python -m tests.test_kafka_connection` | Your machine can reach the broker (needs Kafka running) |
| `python -m tests.test_producer_events` | Event building, heartbeat, malformed kinds, failure reporting |
| `python -m tests.test_consumer_pipeline` | Validation, storage, traces, replay safety, pause/resume, processing errors, rollback, lag arithmetic |
| `python -m tests.test_enrichment` | Parity with Phase 2 on 27 columns, streaming semantics, restart safety, replay |
| `python -m tests.test_agents` | Queue, routing, tools, Gemini client (fake transport), orchestration logging, fallbacks, failures, worker |

---

## 4. Setup and running

### 4.1 Requirements

Python 3.13, Docker Desktop (Compose v2), the Phase 1 and Phase 2 data, and (for the agents) a Gemini API key.

```powershell
python -m pip install -r requirements.txt     # kafka-python, pandas, numpy, scipy, shapely, geopandas, fastapi, uvicorn, httpx
```

Data placement: unzip `bengaluru_urban_data.zip` into `data/raw/` (needs `roads.geojson` and `facilities.geojson`)
and `bengaluru_phase2_outputs.zip` into `data/processed/`.

### 4.2 Configuration

Create `.env` in the project root (keep it out of Git):

```
GEMINI_API_KEY=your-key
GEMINI_MODEL=gemini-3.5-flash-lite
GEMINI_RPM=8
```

Optional: `AGENT_MODE=rules` to never call Gemini, `URBAN_DB=<path>` to move the database,
`KAFKA_BOOTSTRAP=localhost:9092`.
Check your quota in Google AI Studio and change `GEMINI_MODEL` if the default has no free quota for you.

### 4.3 Start everything

```powershell
docker compose up -d
docker compose ps                                  # wait for "healthy"
# first time only, create the topics:
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic urban.events --partitions 1 --replication-factor 1
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic urban.events.dlq --partitions 1 --replication-factor 1
python -m backend.agents.gemini_check              # one tiny live call to verify key, model and quota
```

Then three terminals:

```powershell
python -m backend.streaming.consumer                              # terminal 1
python -m backend.services.agent_worker --max-jobs 3              # terminal 2 (add --rules to skip Gemini)
python -m backend.streaming.producer --rate 10 --limit 600        # terminal 3
```

### 4.4 Inspecting

```powershell
python -m backend.database.db                       # counts, latency, recent messages
python -m backend.database.db --trace REQ_00379     # every pipeline stage of one event
python -m backend.database.agent_store              # job queue and latest orchestrations
python -m backend.database.agent_store REQ_00379    # full agent timeline of one event
python -m backend.streaming.kafka_metrics           # messages, consumed, lag (from the broker)
python -m backend.streaming.control status          # component states
python -m backend.streaming.control pause           # consumer stops reading (producer keeps publishing)
python -m backend.streaming.control resume
```

### 4.5 Resetting for a clean demo

```powershell
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic urban.events
docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic urban.events.dlq
# recreate both topics (commands above), then:
python -m backend.database.db --reset
```

---

## 5. Repository layout

```
GeoAgentic-Urban-Planning/
  backend/
    config.py                      settings, .env loader, thresholds
    database/    db.py, agent_schema.py, agent_store.py
    streaming/   producer.py, consumer.py, validation.py, kafka_metrics.py, control.py
    tools/       spatial_tools.py, infrastructure_tools.py
    services/    enrichment.py, planning_service.py, agent_worker.py, analytics.py
    api/         app.py (FastAPI)
    agents/      llm.py, base.py, router.py, road_agent.py, water_agent.py,
                 traffic_agent.py, coordinator.py, gemini_check.py
  data/raw/        roads.geojson, facilities.geojson, water_tanks.csv, urban_requests.csv, sensor_events.csv
  data/processed/  Phase 2 outputs
  notebooks/       01 data collection + EDA, 02 feature engineering
  tests/           seven test modules (adds test_api, test_end_to_end)
  frontend/        index.html, app.js, style.css (three views, served by the API)
  scripts/         start/stop/reset stack, kafka_local, seed_demo_db, evaluate_priority, evaluate_stream, compare_agents
  docs/            DEMO.md, evaluation_priority.md
  docker-compose.yml, requirements.txt, .env, .gitignore
```

---

## 6. First thing to do: confirm what I could not run for you

I could not run Kafka or the real Gemini API in my environment, so these are verified only offline.
Run them once on your machine:

1. `python -m tests.test_enrichment` and `python -m tests.test_agents` end with "All ... checks passed".
2. `python -m backend.agents.gemini_check` prints "OK". If it fails, the message names the cause (key, model, quota).
3. A live run (section 4.3) with `--limit 600` shows `reasoning {... 'gemini'}` for the agents, and
   `python -m backend.database.agent_store REQ_xxxxx` shows tool calls, one Gemini call per agent, handoffs and the final plan.
4. Pause/resume check from the earlier step still behaves with the enrichment loaded (the consumer now takes a
   few seconds to start because it loads the roads).

Report anything that differs and fix it before building on top of it.

---

## 6b. Added since the previous version

- `backend/api/app.py` + `backend/services/analytics.py`: every endpoint listed in Step 7 below, plus
  `/api/stream/lag-history` (lag sampled every 2 s while the API runs), `/api/ops/high-priority`, `/api/ops/requests/{id}`,
  and `POST /api/agents/worker/pause|resume` (the worker honours the `agent_worker_paused` flag). Run: `python -m backend.api.app`, open http://127.0.0.1:8000.
- Metrics that cannot be measured are `null`; if the broker is unreachable, `kafka` is `{"available": false, "reason": ...}` and lag/DLQ size are `null`. Kafka reads are cached for 1 s (5 s while down).
- `frontend/`: Urban Operations, Stream Processing, Agent Collaboration, updated by Server-Sent Events plus a 5 s poll. Needs internet for Leaflet, Chart.js and map tiles (CDN).
- `scripts/`: `start_stack.sh [--rules]`, `stop_stack.sh`, `reset_stack.sh`, `seed_demo_db.py` (offline preview using Phase 2 scores), `evaluate_priority.py`, `evaluate_stream.py`.
- `tests/test_api.py` and `tests/test_end_to_end.py` (offline; `--live` runs against the real stack and wipes the database).
- `docs/DEMO.md`, `docs/evaluation_priority.md`.
- `data/raw/roads.geojson` is gitignored. If you lack it, it can be recovered exactly from the folium map embedded in notebook 01 (cell 22); this was done here and `test_enrichment` confirmed parity with Phase 2 on all 27 columns.
- `scripts/kafka_local.sh start|stop|topics`: single-node Kafka 3.9.1 (KRaft) without Docker (Java 11+). `start_stack.sh` uses it automatically when Docker is absent.

**Verified on a live stack (local Kafka 3.9.1, agents in `--rules` mode, no Gemini key):** all seven test modules pass, including
`test_kafka_connection` and `test_end_to_end --live` (208 produced = 208 consumed, 8 malformed rejected, lag grew while paused and drained to 0).
Throughput/latency (`docs/evaluation_stream.md`): at 5, 20, 50 ev/s target, achieved 4.9, 18.7, 43.0 ev/s, p50 ~9.7 ms, p95 11-12 ms, max ~111 ms.
**Still unverified:** the real Gemini API. With a key: `python3 -m backend.agents.gemini_check`, then `python3 -m scripts.compare_agents --events 5` (Gemini vs rules on the same events, each on its own database copy; `--fake` for a dry run).

**Priority sensitivity result** (`docs/evaluation_priority.md`, offline, 1,000 synthetic requests): the baseline reproduces the 198 High
requests. Shifting one weight by 0.10 changes 7 to 14 % of categories and keeps 68 to 84 % overlap of the High set; equal weights keep only 61 %;
moving the High threshold by 5 points changes the High count from 198 to 345 (at 60) or 76 (at 70). So the High set is more sensitive to the threshold than to any single weight. Report this.

## 7. What remains to finish the project (status: steps 7 to 9 are written; verification below)

### Step 7: Backend API (FastAPI + Uvicorn) — built, offline-tested

New dependencies: `fastapi`, `uvicorn`. The API reads SQLite and Kafka offsets; the browser never talks to Kafka.

Planned endpoints:

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Component states (producer, consumer, agent worker, Kafka reachable) |
| `GET /api/stream/metrics` | Produced, consumed, processed, failures, throughput (events per second over 10 s and 60 s), latency (average, p95, max), lag per partition, DLQ size |
| `GET /api/stream/events?limit=` | Recent events with id, type, severity, timestamps, status, priority |
| `GET /api/stream/events/{id}/trace` | Pipeline stages with timestamps |
| `POST /api/stream/consumer/pause`, `.../resume` | Sets the `consumer_paused` flag |
| `GET /api/ops/summary` | Counts by type, high-severity count, events over time |
| `GET /api/ops/map` | Requests, tanks and sensors as GeoJSON with priority and status |
| `GET /api/agents/orchestrations`, `GET /api/agents/orchestrations/{event_id}` | List, and full detail: routing (selected and skipped with reasons), runs, steps, final plan |
| `GET /api/live` (Server-Sent Events) | Pushes new events, status changes and orchestration updates |

Also: a small analytics module for the required stream analytics (counts by type, high-severity count,
event frequency over time, geographic distribution, processing latency), API tests, and a flag plus endpoint
for pausing the agent worker if wanted.

Acceptance: every number comes from the database or the broker, no random or hard-coded values, and a metric
that cannot be measured is returned as unavailable.

### Step 8: Frontend (single page, three views) — built, needs a browser check

Suggested stack: static HTML, JavaScript, Leaflet (map) and Chart.js, served by FastAPI (no build step).

**Urban Operations**
- Map of requests (colour by priority), water tanks (colour by stress), optional sensors
- Live event feed, counts by type and severity, high-priority list
- Click a request to see its features, priority breakdown and, if available, the agent recommendation
- Synthetic data labelled as synthetic

**Stream Processing**
- Pipeline diagram: Producer, Kafka topic, Consumer, Geospatial processing, Priority calculation, Database, Agent orchestration, with live counts and component state on each node
- Metrics: produced, consumed, processed, failed, throughput, latency, lag
- Recent events table with a status column; click an event to see its stage timeline
- Producer and consumer status (running, idle, paused, offline, error)
- Pause and Resume buttons, with the lag chart visibly growing and draining

**Agent Collaboration**
- List of orchestrations; for one event: which agents were selected and which were skipped, each with the reason
- Per agent: status, tool calls with arguments and results, the Gemini call (model, latency, tokens) or the fallback label, the finding and its evidence
- Handoff arrows to the coordinator and the coordinator's final plan, dependencies and rationale
- A timeline with timestamps and any errors; reasoning label (`gemini`, `rules`, `rules_fallback`) shown honestly

### Step 9: Integration, evaluation and demo — partly done (see 6b)

- A script to start the whole stack (compose, consumer, worker, API) and a clean-reset script.
- End-to-end test: produce events, assert metrics, traces, queue, orchestrations and API output agree.
- Evaluation for the report:
  - Gemini against rules: agreement on assessment and decision, latency per event, calls per event, fallback rate
  - Sensitivity of the priority weights and thresholds
  - Throughput and latency at 5, 20 and 50 events per second
  - Consumer pause/resume and crash-recovery results
- Demo script: one flow showing Kafka processing (including pause and resume), one showing agent collaboration on a High-priority event with a cross-domain dependency.

### Known issues and things to tune

- **Decisions skew to "escalate"** in rules mode (53 of 93) because many queued events are severity 9 to 10. Revisit the assessment thresholds.
- **Router and agents see slightly different sensor data.** The router uses the readings available when the request was scored; the agents re-read the live context when they run (so they can see newer readings).
- **Sensor values are rounded to 3 decimals** in Kafka messages, so rescoring after the stream differs from Phase 2 by rounding only.
- **Live scores are lower than batch scores** early in the stream (fewer neighbours). Decide whether to keep this or add a re-scoring pass.
- **Gemini quota.** A full run needs about 260 calls; use `--max-jobs`, a small `--limit`, or a paid tier. The default model name may need changing.
- **One partition** is used for strict ordering. Scaling out would need more partitions and changes to the lag display.
- **SQLite** has one writer at a time; fine for this prototype at these rates.
- **Priority weights are heuristic**, not a validated policy. Say so in the report.

### Optional extensions (only if time allows)

- Let Gemini choose tools through function calling (needs more calls per agent).
- Agent memory of past decisions for the same area.
- Mark a request Resolved from the UI and re-run the agents.
- Package every service in Docker Compose.
- Re-score all requests after the stream ends and compare with Phase 2.

---

## 8. Suggested order of work

| Order | Task | Rough effort |
|---|---|---|
| 1 | Confirm Step 5 and Step 6 on your machine (section 6) | 1 session |
| 2 | Backend API with the endpoints above and tests | 2 sessions |
| 3 | Stream Processing view (most valuable for the Kafka demonstration) | 1 to 2 sessions |
| 4 | Agent Collaboration view | 1 to 2 sessions |
| 5 | Urban Operations view | 1 session |
| 6 | Integration test, start/reset scripts, demo script | 1 session |
| 7 | Evaluation runs, tuning, report | 1 to 2 sessions |

---

## 9. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `NoBrokersAvailable` | Kafka is not healthy yet or port 9092 is in use. Run `docker compose ps` |
| Python hangs on a send | Wrong `KAFKA_ADVERTISED_LISTENERS` in `docker-compose.yml` |
| `database is locked` | The database is inside OneDrive. Keep it at `~/geoagentic-data/urban.db` |
| Consumer takes several seconds to start | It loads 102,540 road segments; this is expected |
| `gemini_check` fails with 404 or "limit 0" | The model has no free quota for your key. Set `GEMINI_MODEL` to another model |
| Agents all say `rules_fallback` | Gemini returned an error or quota is exhausted; the step log shows the reason |
| Agents all say `rules` | No `GEMINI_API_KEY` found, or `AGENT_MODE=rules`. Check `.env` |
| Odd old results after changes | Recreate the topics and run `python -m backend.database.db --reset` |
| `ModuleNotFoundError: backend` | Run commands from the project root with `python -m ...` |