#!/usr/bin/env bash
# Runs a single-node Kafka (KRaft) WITHOUT Docker, same settings as docker-compose.yml. Needs Java 11+.
#   scripts/kafka_local.sh start | stop | topics
# KAFKA_HOME defaults to ~/opt/kafka_2.13-3.9.1 (download: https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz)
set -euo pipefail
KAFKA_HOME=${KAFKA_HOME:-$HOME/opt/kafka_2.13-3.9.1}
DATA=${KAFKA_DATA:-$HOME/geoagentic-data/kafka}
CONF=$DATA/server.properties
case "${1:-start}" in
start)
  if "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 >/dev/null 2>&1; then
    echo "Kafka already running on localhost:9092"; "$0" topics; exit 0
  fi
  mkdir -p "$DATA/logs"
  cat > "$CONF" <<PROPS
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$DATA/logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
PROPS
  [ -f "$DATA/logs/meta.properties" ] || "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$CONF"
  LOG_DIR=$DATA/app-logs nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF" > "$DATA/server.out" 2>&1 &
  echo "Kafka starting (log: $DATA/server.out)"
  for _ in $(seq 1 60); do "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 >/dev/null 2>&1 && break; sleep 1; done
  "$0" topics ;;
topics)
  for t in urban.events urban.events.dlq; do
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
  done ;;
stop) "$KAFKA_HOME/bin/kafka-server-stop.sh" ;;
esac
