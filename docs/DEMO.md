# Demo script (about 8 minutes)

Prerequisites: Docker running, `.env` with `GEMINI_API_KEY` (or use `--rules`), `roads.geojson` in `data/raw/`.

```bash
scripts/reset_stack.sh        # only if there is old data (asks first)
scripts/start_stack.sh        # Kafka, topics, consumer, agent worker, API.   add --rules to skip Gemini
python -m backend.agents.gemini_check      # optional: one live call to confirm key, model and quota
```
Open http://127.0.0.1:8000. The banner states that tanks, requests and sensors are synthetic.

## Flow 1: Kafka processing, with pause and resume (Stream Processing tab)
1. Start the stream: `python -m backend.streaming.producer --rate 10 --limit 600 --bad-every 25`.
2. Point at the pipeline diagram: every node has a live count and the component state (running / idle / paused / offline).
   Throughput (10 s and 60 s), latency (avg, p95, max), lag and DLQ size are read from the database and the broker.
3. Click a stored event: the stage timeline shows PRODUCED, PUBLISHED, CONSUMED, VALIDATED, ENRICHED, PRIORITISED, STORED
   with real timestamps and the time spent between stages. Click a rejected event: it stops at REJECTED with the reason.
4. Press **Pause consumer** while the producer is running. The consumer state becomes `paused`, stored count freezes,
   the lag chart grows. Press **Resume consumer**: the backlog drains to 0. (Nothing is lost: offsets are committed after SQLite.)
5. Optional: `docker stop urban-kafka` shows `Kafka unreachable` and lag `n/a` rather than a made-up number.

## Flow 2: agent collaboration on a High-priority event (Agent Collaboration tab)
1. Pick an orchestration for a PIPELINE_LEAK or ROAD_DAMAGE near a stressed tank (cross-domain dependency). If none exists yet:
   `python -m backend.services.agent_worker --max-jobs 3`.
2. Routing panel: agents selected (with reasons) and agents skipped (with reasons).
3. Each agent run: tool calls with arguments and results, the Gemini call (model, latency) or the fallback label, finding and evidence.
   The label is shown honestly: `gemini`, `rules`, or `rules_fallback`.
4. Handoffs go to the Planning Coordinator, whose final plan shows the decision, owners, dependencies and rationale.
5. Back on **Urban Operations**: click the same request on the map. The detail panel shows the priority breakdown
   (severity 0.35, domain stress 0.25, facility impact 0.20, complaint density 0.20) and the agent recommendation.

## Checks to run before presenting
```bash
python -m tests.test_end_to_end --live      # wipes the database, runs the stream, checks pause/resume and lag
python -m scripts.evaluate_stream --rates 5 20 50 --limit 300      # writes docs/evaluation_stream.md
python -m scripts.evaluate_priority                                 # writes docs/evaluation_priority.md (offline)
```
Caveat to say out loud: priority weights are heuristic, not validated municipal policy.
