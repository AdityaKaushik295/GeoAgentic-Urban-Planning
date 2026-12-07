#!/usr/bin/env bash
# Starts Kafka (Docker), creates the topics, then the consumer, agent worker and API in the background.
# Usage: scripts/start_stack.sh [--rules]      (--rules = agents never call Gemini)
# Logs: logs/*.log   Stop: scripts/stop_stack.sh   Then start a producer yourself (see docs/DEMO.md).
set -euo pipefail
PY=${PYTHON:-$(command -v python || command -v python3)}
cd "$(dirname "$0")/.."
mkdir -p logs
WORKER_ARGS=""; [ "${1:-}" = "--rules" ] && WORKER_ARGS="--rules"

if command -v docker >/dev/null 2>&1; then
  docker compose up -d
  echo "Waiting for Kafka to be healthy..."
  for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' urban-kafka 2>/dev/null || echo none)" = "healthy" ] && break
    sleep 2
  done
  for t in urban.events urban.events.dlq; do
    docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
      --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
  done
else
  echo "Docker not found: using a local Kafka install (scripts/kafka_local.sh)"
  scripts/kafka_local.sh start
fi

start() {  # name, command...
  local name=$1; shift
  nohup "$@" > "logs/$name.log" 2>&1 &
  echo $! > "logs/$name.pid"; echo "started $name (pid $!)"
}
start consumer "$PY" -m backend.streaming.consumer
start agent_worker "$PY" -m backend.services.agent_worker $WORKER_ARGS
start api "$PY" -m backend.api.app
echo "Dashboard: http://127.0.0.1:8000   (consumer start-up takes a few seconds: it loads the road network)"
