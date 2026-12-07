#!/usr/bin/env bash
# Clean slate for a demo: stops services, recreates both topics, wipes the database. Asks before deleting.
set -euo pipefail
PY=${PYTHON:-$(command -v python || command -v python3)}
cd "$(dirname "$0")/.."
read -r -p "Delete the Kafka topics and ALL data in the database? type yes: " ok
[ "$ok" = "yes" ] || { echo aborted; exit 1; }
scripts/stop_stack.sh
if command -v docker >/dev/null 2>&1; then K="docker exec urban-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
else K="${KAFKA_HOME:-$HOME/opt/kafka_2.13-3.9.1}/bin/kafka-topics.sh --bootstrap-server localhost:9092"; fi
for t in urban.events urban.events.dlq; do $K --delete --if-exists --topic "$t"; done
sleep 2
for t in urban.events urban.events.dlq; do $K --create --topic "$t" --partitions 1 --replication-factor 1; done
"$PY" - <<'PY'
from backend.database import db
db.reset(db.connect()); print("Database reset.")
PY
echo "Clean. Run scripts/start_stack.sh"
