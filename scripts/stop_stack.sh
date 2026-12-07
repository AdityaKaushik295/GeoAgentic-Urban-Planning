#!/usr/bin/env bash
# Stops the background services started by start_stack.sh (Kafka keeps running; use `docker compose down` to stop it).
cd "$(dirname "$0")/.."
for name in consumer agent_worker api; do
  if [ -f "logs/$name.pid" ]; then kill "$(cat logs/$name.pid)" 2>/dev/null && echo "stopped $name"; rm -f "logs/$name.pid"; fi
done
