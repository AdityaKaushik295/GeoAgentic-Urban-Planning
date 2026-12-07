from kafka import KafkaProducer, KafkaConsumer
import json, time

BOOTSTRAP = "localhost:9092"
TOPIC = "urban.events"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)
marker = {"test": "python-roundtrip", "ts": time.time()}
producer.send(TOPIC, marker).get(timeout=10)   # .get() blocks until the broker confirms
producer.flush()
print("Sent:", marker)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
)


def _decode(b):
    """The topic also holds deliberately malformed messages (producer --bad-every); skip those."""
    try:
        return json.loads(b.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None


found = any(_decode(msg.value) == marker for msg in consumer)
print("Round trip OK" if found else "FAILED: marker not found")